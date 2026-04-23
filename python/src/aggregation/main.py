import os
import logging
import bisect
import signal

from common import middleware, message_protocol, fruit_item

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
SUM_AMOUNT = int(os.environ["SUM_AMOUNT"])
SUM_PREFIX = os.environ["SUM_PREFIX"]
AGGREGATION_AMOUNT = int(os.environ["AGGREGATION_AMOUNT"])
AGGREGATION_PREFIX = os.environ["AGGREGATION_PREFIX"]
TOP_SIZE = int(os.environ["TOP_SIZE"])


class AggregationFilter:

    def __init__(self):
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{ID}"]
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE
        )
        self.tops_by_client = {}
        self.eof_counts_by_client = {}

    def _handle_sigterm(self, signum, frame):
        logging.info("SIGTERM received, stopping Aggregation consumers...")
        try:
            self.input_exchange.stop_consuming()
        except Exception as e:
            logging.error(f"Error stopping input_exchange: {e}")

    def _process_data(self, client_id, fruit, amount):
        logging.info(f"Processing data message for client {client_id}")
        if client_id not in self.tops_by_client:
            self.tops_by_client[client_id] = []
            
        client_top = self.tops_by_client[client_id]
        
        for i in range(len(client_top)):
            if client_top[i].fruit == fruit:
                updated_item = client_top.pop(i) + fruit_item.FruitItem(
                    fruit, amount
                )
                bisect.insort(client_top, updated_item)
                return
                
        bisect.insort(client_top, fruit_item.FruitItem(fruit, amount))

    def _process_eof(self, client_id):
        self.eof_counts_by_client[client_id] = self.eof_counts_by_client.get(client_id, 0) + 1
        
        if self.eof_counts_by_client[client_id] == SUM_AMOUNT:
            logging.info(f"Received all EOFs for client {client_id}. Emitting top...")
            
            self.eof_counts_by_client.pop(client_id)
            client_top = self.tops_by_client.pop(client_id, [])
            
            fruit_chunk = list(client_top[-TOP_SIZE:])
            fruit_chunk.reverse()
            fruit_top_serialized = list(
                map(
                    lambda item: (item.fruit, item.amount),
                    fruit_chunk,
                )
            )
            self.output_queue.send(message_protocol.internal.serialize([client_id, fruit_top_serialized]))

    def process_messsage(self, message, ack, nack):
        logging.info("Process message")
        fields = message_protocol.internal.deserialize(message)
        if len(fields) == 3:
            self._process_data(*fields)
        elif len(fields) == 1:
            self._process_eof(fields[0])
        ack()

    def start(self):
        self.input_exchange.start_consuming(self.process_messsage)

    def close(self):
        for resource in [self.input_exchange, self.output_queue]:
            if resource:
                try:
                    resource.close()
                except Exception as e:
                    logging.error(f"Error closing resource: {e}")


def main():
    logging.basicConfig(level=logging.INFO)
    aggregation_filter = AggregationFilter()
    signal.signal(signal.SIGTERM, aggregation_filter._handle_sigterm)
    try:
        aggregation_filter.start()
    finally:
        aggregation_filter.close()
    return 0


if __name__ == "__main__":
    main()
