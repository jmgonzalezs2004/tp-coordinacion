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

        # Conteo local de mensajes procesados por cliente
        self.local_counts = {}  # { client_id: int }
        # Total de mensajes enviados por el Gateway por cliente (llega con el EOF)
        self.total_sent = {}  # { client_id: int }
        # Votos recibidos de otros Sums: { client_id: { sum_id: count } }
        self.votes = {}
        # Flag para saber si ya se hizo flush de un cliente (idempotencia)
        self.flushed_clients = set()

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

            # Incrementar conteo local para el Counting Barrier Protocol
            self.local_counts[client_id] = self.local_counts.get(client_id, 0) + 1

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

    def _try_commit(self, client_id):
        """
        Verifica si se puede hacer commit (flush) para un cliente.
        Condiciones:
          1. Tenemos el total_sent del Gateway
          2. Tenemos votos de TODOS los SUM_AMOUNT nodos Sum
          3. La suma de todos los votos == total_sent
        Si se cumplen, hacemos flush de forma descentralizada (cada Sum lo decide independientemente).
        """
        with self.lock:
            if client_id in self.flushed_clients:
                return
            if client_id not in self.total_sent:
                return
            if client_id not in self.votes:
                return
            if len(self.votes[client_id]) < SUM_AMOUNT:
                return

            total = sum(self.votes[client_id].values())
            expected = self.total_sent[client_id]

            if total < expected:
                logging.info(
                    f"[BARRIER] client {client_id}: votes sum {total} < expected {expected}. "
                    f"Waiting for updated votes..."
                )
                return

            if total != expected:
                logging.error(
                    f"[BARRIER] client {client_id}: votes sum {total} != expected {expected}. "
                    f"Data integrity issue!"
                )
                return

            logging.info(
                f"[BARRIER] COMMIT for client {client_id}: "
                f"all {SUM_AMOUNT} Sums voted, total {total} == expected {expected}. Flushing!"
            )
            self.flushed_clients.add(client_id)

            # Limpiar estado del protocolo para este cliente
            self.total_sent.pop(client_id, None)
            self.votes.pop(client_id, None)
            self.local_counts.pop(client_id, None)

        # Ejecutar flush fuera del lock (es thread-safe porque ya marcamos flushed)
        self._process_eof(client_id)

    def _send_vote(self, client_id):
        """Enviar nuestro voto (conteo local) por el exchange de control."""
        with self.lock:
            count = self.local_counts.get(client_id, 0)

        logging.info(f"[BARRIER] Sum {ID} sending VOTE for client {client_id}: count={count}")
        self.control_sender.send(
            message_protocol.internal.serialize(["VOTE", client_id, ID, count])
        )

    def process_data_messsage(self, message, ack, nack):
        fields = message_protocol.internal.deserialize(message)
        if len(fields) == 3:
            client_id, fruit, amount = fields
            self._process_data(client_id, fruit, amount)

            # Si ya recibimos el PREPARE para este cliente, enviar voto actualizado
            # (puede que hayamos procesado datos que estaban rezagados en la cola)
            with self.lock:
                has_prepare = client_id in self.total_sent
            if has_prepare:
                self._send_vote(client_id)
                self._try_commit(client_id)

        elif len(fields) == 2:
            # EOF del Gateway: [client_id, total_sent]
            client_id = fields[0]
            total_sent = int(fields[1])
            logging.info(
                f"Received EOF from queue for client {client_id} with total_sent={total_sent}. "
                f"Broadcasting PREPARE to control exchange."
            )
            # Fase 1: Anunciar PREPARE a todos los Sums via control exchange
            self.control_sender.send(
                message_protocol.internal.serialize(["PREPARE", client_id, total_sent])
            )

        elif len(fields) == 1:
            # Retrocompatibilidad: EOF sin conteo (no debería ocurrir con el nuevo Gateway)
            client_id = fields[0]
            logging.warning(
                f"Received legacy EOF (no total_sent) for client {client_id}. "
                f"Falling back to immediate flush."
            )
            self._process_eof(client_id)

        ack()

    def process_control_message(self, message, ack, nack):
        fields = message_protocol.internal.deserialize(message)
        msg_type = fields[0]

        if msg_type == "PREPARE":
            # Fase 1: Recibimos el anuncio de que el Gateway terminó de enviar
            client_id = fields[1]
            total_sent = int(fields[2])
            logging.info(
                f"[BARRIER] Received PREPARE for client {client_id}, total_sent={total_sent}"
            )
            with self.lock:
                self.total_sent[client_id] = total_sent

            # Enviar nuestro voto inmediatamente con el conteo actual
            self._send_vote(client_id)
            self._try_commit(client_id)

        elif msg_type == "VOTE":
            # Fase 2: Recibimos el voto de un Sum (puede ser el nuestro o de otro)
            client_id = fields[1]
            sum_id = int(fields[2])
            count = int(fields[3])
            logging.info(
                f"[BARRIER] Received VOTE from Sum {sum_id} for client {client_id}: count={count}"
            )
            with self.lock:
                if client_id not in self.votes:
                    self.votes[client_id] = {}
                # Siempre guardar el último valor (el voto puede actualizarse)
                self.votes[client_id][sum_id] = count

            self._try_commit(client_id)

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
