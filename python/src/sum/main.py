import os
import logging
import threading
import hashlib
import signal

from common import middleware, message_protocol, fruit_item

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
SUM_AMOUNT = int(os.environ["SUM_AMOUNT"])
SUM_PREFIX = os.environ["SUM_PREFIX"]
SUM_CONTROL_EXCHANGE = "SUM_CONTROL_EXCHANGE"
AGGREGATION_AMOUNT = int(os.environ["AGGREGATION_AMOUNT"])
AGGREGATION_PREFIX = os.environ["AGGREGATION_PREFIX"]

class SumFilter:
    def __init__(self):
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )
        self.control_sender = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, SUM_CONTROL_EXCHANGE, ["control"]
        )
        self.state_by_client = {}
        self.control_output_exchanges = []
        self.lock = threading.Lock()
        self.shutdown_event = threading.Event()
        self.control_receiver = None
        self.control_thread = None

    def _handle_sigterm(self, signum, frame):
        logging.info("SIGTERM received, stopping Sum consumers...")
        self.shutdown_event.set()
        try:
            self.input_queue.stop_consuming()
        except Exception as e:
            logging.error(f"Error stopping input_queue: {e}")
        try:
            if self.control_receiver:
                self.control_receiver.stop_consuming()
        except Exception as e:
            logging.error(f"Error stopping control_receiver: {e}")

    def _process_data(self, client_id, fruit, amount):
        logging.info(f"Process data for client {client_id}")
        with self.lock:
            if client_id not in self.state_by_client:
                self.state_by_client[client_id] = {}
                
            self.state_by_client[client_id][fruit] = self.state_by_client[client_id].get(
                fruit, fruit_item.FruitItem(fruit, 0)
            ) + fruit_item.FruitItem(fruit, int(amount))

    def _get_aggregator_index(self, fruit: str, client_id: str) -> int:
        key = f"{fruit}:{client_id}"
        hash_val = int(hashlib.md5(key.encode('utf-8')).hexdigest(), 16)
        return hash_val % AGGREGATION_AMOUNT

    def _process_eof(self, client_id):
        with self.lock:
            if client_id not in self.state_by_client:
                return
            client_data = self.state_by_client.pop(client_id)

        logging.info(f"Sending data messages by hash for client {client_id}")
        
        for final_fruit_item in client_data.values():
            fruit = final_fruit_item.fruit
            amount = final_fruit_item.amount
            
            aggregator_index = self._get_aggregator_index(fruit, client_id)
            data_output_exchange = self.control_output_exchanges[aggregator_index]
            
            data_output_exchange.send(
                message_protocol.internal.serialize(
                    [client_id, fruit, amount]
                )
            )

        logging.info(f"Broadcasting EOF message for client {client_id} to Aggregators")
        for data_output_exchange in self.control_output_exchanges:
            data_output_exchange.send(message_protocol.internal.serialize([client_id]))


    def process_data_messsage(self, message, ack, nack):
        fields = message_protocol.internal.deserialize(message)
        if len(fields) == 3:
            client_id, fruit, amount = fields
            self._process_data(client_id, fruit, amount)
        elif len(fields) == 1:
            client_id = fields[0]
            logging.info(f"Received EOF from queue. Broadcasting to control exchange for client {client_id}")
            self.control_sender.send(message_protocol.internal.serialize([client_id]))
        ack()

    def process_control_message(self, message, ack, nack):
        import time
        fields = message_protocol.internal.deserialize(message)
        client_id = fields[0]
        logging.info(f"Received EOF from control exchange for client {client_id}. Waiting 1s for trailing data...")
        
        # Esto "soluciona" el problema de que lleguen los mensajes de control antes que los datos,
        # No es robusto, pero temporalmente sirve. La solucion mas sencilla que arreglaria todo de raiz seria 
        # Que el Gateway haga broadcast de los EOF y listo, nos aseguramos que no paso por las propiedades del channel de rabbit
        
        time.sleep(1)
        
        self._process_eof(client_id)
        ack()

    def start_control_worker(self):
        for i in range(AGGREGATION_AMOUNT):
            data_output_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{i}"]
            )
            self.control_output_exchanges.append(data_output_exchange)

        self.control_receiver = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, SUM_CONTROL_EXCHANGE, ["control"]
        )
        self.control_receiver.start_consuming(self.process_control_message)

    def start(self):
        self.control_thread = threading.Thread(target=self.start_control_worker)
        self.control_thread.start()
        
        self.input_queue.start_consuming(self.process_data_messsage)
        self.control_thread.join()

    def close(self):
        for resource in [self.input_queue, self.control_sender, self.control_receiver] + self.control_output_exchanges:
            if resource:
                try:
                    resource.close()
                except Exception as e:
                    logging.error(f"Error closing resource: {e}")

def main():
    logging.basicConfig(level=logging.INFO)
    sum_filter = SumFilter()
    signal.signal(signal.SIGTERM, sum_filter._handle_sigterm)
    try:
        sum_filter.start()
    finally:
        sum_filter.close()
    return 0


if __name__ == "__main__":
    main()
