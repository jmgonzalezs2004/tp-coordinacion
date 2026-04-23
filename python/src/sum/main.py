import os
import logging
import threading
import hashlib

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
        self.data_output_exchanges = []
        for i in range(AGGREGATION_AMOUNT):
            data_output_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{i}"]
            )
            self.data_output_exchanges.append(data_output_exchange)
        self.state_by_client = {}

    def _process_data(self, client_id, fruit, amount):
        logging.info(f"Process data for client {client_id}")
        if client_id not in self.state_by_client:
            self.state_by_client[client_id] = {}
            
        self.state_by_client[client_id][fruit] = self.state_by_client[client_id].get(
            fruit, fruit_item.FruitItem(fruit, 0)
        ) + fruit_item.FruitItem(fruit, int(amount))

    def _get_aggregator_index(self, fruit: str) -> int:
        hash_val = int(hashlib.md5(fruit.encode('utf-8')).hexdigest(), 16)
        return hash_val % AGGREGATION_AMOUNT

    def _process_eof(self, client_id):
        if client_id not in self.state_by_client:
            return

        logging.info(f"Sending data messages by hash for client {client_id}")
        client_data = self.state_by_client.pop(client_id)
        
        for final_fruit_item in client_data.values():
            fruit = final_fruit_item.fruit
            amount = final_fruit_item.amount
            
            aggregator_index = self._get_aggregator_index(fruit)
            data_output_exchange = self.data_output_exchanges[aggregator_index]
            
            data_output_exchange.send(
                message_protocol.internal.serialize(
                    [client_id, fruit, amount]
                )
            )

        logging.info(f"Broadcasting EOF message for client {client_id}")
        for data_output_exchange in self.data_output_exchanges:
            data_output_exchange.send(message_protocol.internal.serialize([client_id]))


    def process_data_messsage(self, message, ack, nack):
        fields = message_protocol.internal.deserialize(message)
        if len(fields) == 3:
            client_id, fruit, amount = fields
            self._process_data(client_id, fruit, amount)
        elif len(fields) == 1:
            client_id = fields[0]
            self._process_eof(client_id)
        ack()

    def start(self):
        self.input_queue.start_consuming(self.process_data_messsage)

def main():
    logging.basicConfig(level=logging.INFO)
    sum_filter = SumFilter()
    sum_filter.start()
    return 0


if __name__ == "__main__":
    main()
