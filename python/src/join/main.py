import os
import logging
import signal

from common import middleware, message_protocol, fruit_item

MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
SUM_AMOUNT = int(os.environ["SUM_AMOUNT"])
SUM_PREFIX = os.environ["SUM_PREFIX"]
AGGREGATION_AMOUNT = int(os.environ["AGGREGATION_AMOUNT"])
AGGREGATION_PREFIX = os.environ["AGGREGATION_PREFIX"]
TOP_SIZE = int(os.environ["TOP_SIZE"])


class JoinFilter:

    def __init__(self):
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE
        )
        self.partial_tops_by_client = {}
        self.eof_counts_by_client = {}

    def _handle_sigterm(self, signum, frame):
        logging.info("SIGTERM received, stopping Join consumers...")
        try:
            self.input_queue.stop_consuming()
        except Exception as e:
            logging.error(f"Error stopping input_queue: {e}")

    def process_messsage(self, message, ack, nack):
        logging.info("Received partial top")
        fields = message_protocol.internal.deserialize(message)
        client_id, partial_top = fields[0], fields[1]
        
        if client_id not in self.partial_tops_by_client:
            self.partial_tops_by_client[client_id] = []
            
        self.partial_tops_by_client[client_id].extend(partial_top)
        self.eof_counts_by_client[client_id] = self.eof_counts_by_client.get(client_id, 0) + 1
        
        if self.eof_counts_by_client[client_id] == AGGREGATION_AMOUNT:
            logging.info(f"Received all partial tops for client {client_id}. Emitting final top...")
            
            mega_list = self.partial_tops_by_client.pop(client_id)
            self.eof_counts_by_client.pop(client_id)
            
            mega_list.sort(key=lambda x: x[1], reverse=True)
            final_top = mega_list[:TOP_SIZE]
            
            self.output_queue.send(message_protocol.internal.serialize([client_id, final_top]))
        
        ack()

    def start(self):
        self.input_queue.start_consuming(self.process_messsage)

    def close(self):
        for resource in [self.input_queue, self.output_queue]:
            if resource:
                try:
                    resource.close()
                except Exception as e:
                    logging.error(f"Error closing resource: {e}")


def main():
    logging.basicConfig(level=logging.INFO)
    join_filter = JoinFilter()
    signal.signal(signal.SIGTERM, join_filter._handle_sigterm)
    try:
        join_filter.start()
    finally:
        join_filter.close()

    return 0


if __name__ == "__main__":
    main()
