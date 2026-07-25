import argparse
import json
import socket
import threading
import time

from kazoo.client import KazooClient
from kazoo.exceptions import NodeExistsError


ZOOKEEPER_HOST = "127.0.0.1:2181"


def message_sequence(chat_message):
    return chat_message["sequence"]


class DistributedServer:
    def __init__(self, port):
        self.port = port
        self.server_id = f"server-{port}"
        self.server_address = f"127.0.0.1:{port}"

        self.zk = KazooClient(hosts=ZOOKEEPER_HOST)

        self.election_path = None
        self.candidate_name = None

        self.current_role = None
        self.current_leader_id = None

        self.active_servers = {}

        self.chat_history = []
        self.next_sequence = 1

        self.state_lock = threading.Lock()
        self.clients_lock = threading.Lock()
        self.ordering_lock = threading.Lock()

        self.connected_clients = {}

        self.stop_event = threading.Event()
        self.tcp_ready_event = threading.Event()

        self.server_socket = None
        self.tcp_start_error = None

    def start(self):
        try:
            print(f"Starting {self.server_id}...")
            print("Connecting to ZooKeeper...")

            self.zk.start(timeout=10)

            print("Connected to ZooKeeper.")

            self.zk.ensure_path("/chat")
            self.zk.ensure_path("/chat/servers")
            self.zk.ensure_path("/chat/election")

            # Start TCP before publishing the server in ZooKeeper
            self.start_tcp_server()

            self.register_server()
            self.join_election()
            self.start_watches()

            self.synchronize_state()

            print()
            print(f"{self.server_id} is running.")
            print("Press Ctrl+C to stop this server.")
            print()

            while not self.stop_event.is_set():
                time.sleep(1)

        except KeyboardInterrupt:
            print()
            print(f"Stopping {self.server_id}...")

        except Exception as error:
            print()
            print("Server error:")
            print(error)

        finally:
            self.disconnect()

    def start_tcp_server(self):
        tcp_thread = threading.Thread(
            target=self.run_tcp_server,
            daemon=True
        )

        tcp_thread.start()

        tcp_started = self.tcp_ready_event.wait(timeout=10)

        if not tcp_started:
            raise RuntimeError(
                "TCP server did not start within 10 seconds."
            )

        if self.tcp_start_error is not None:
            raise RuntimeError(
                f"TCP server failed: {self.tcp_start_error}"
            )

    def run_tcp_server(self):
        try:
            self.server_socket = socket.socket(
                socket.AF_INET,
                socket.SOCK_STREAM
            )

            self.server_socket.setsockopt(
                socket.SOL_SOCKET,
                socket.SO_REUSEADDR,
                1
            )

            self.server_socket.bind(
                ("127.0.0.1", self.port)
            )

            self.server_socket.listen()
            self.server_socket.settimeout(1)

            print(
                f"TCP server listening on "
                f"127.0.0.1:{self.port}"
            )

            self.tcp_ready_event.set()

            while not self.stop_event.is_set():
                try:
                    connection_socket, connection_address = (
                        self.server_socket.accept()
                    )

                    connection_thread = threading.Thread(
                        target=self.handle_connection,
                        args=(
                            connection_socket,
                            connection_address
                        ),
                        daemon=True
                    )

                    connection_thread.start()

                except socket.timeout:
                    continue

                except OSError:
                    break

        except Exception as error:
            self.tcp_start_error = error
            self.tcp_ready_event.set()
            self.stop_event.set()

    def register_server(self):
        server_path = (
            f"/chat/servers/{self.server_id}"
        )

        try:
            self.zk.create(
                server_path,
                value=self.server_address.encode("utf-8"),
                ephemeral=True
            )

            print(
                f"Registered server: {server_path}"
            )

        except NodeExistsError:
            raise RuntimeError(
                f"{self.server_id} is already registered. "
                "Make sure another copy is not running."
            )

    def join_election(self):
        self.election_path = self.zk.create(
            "/chat/election/candidate-",
            value=self.server_id.encode("utf-8"),
            ephemeral=True,
            sequence=True
        )

        self.candidate_name = (
            self.election_path.split("/")[-1]
        )

        print(
            f"Election node: {self.election_path}"
        )

    def start_watches(self):
        @self.zk.ChildrenWatch("/chat/election")
        def watch_election(candidates):
            self.update_role(candidates)

        @self.zk.ChildrenWatch("/chat/servers")
        def watch_servers(servers):
            self.update_active_servers(servers)

    def update_active_servers(self, servers):
        updated_servers = {}

        for server_id in servers:
            server_path = (
                f"/chat/servers/{server_id}"
            )

            try:
                server_data, _ = self.zk.get(
                    server_path
                )

                server_address = (
                    server_data.decode("utf-8")
                )

                updated_servers[server_id] = (
                    server_address
                )

            except Exception:
                continue

        with self.state_lock:
            self.active_servers = updated_servers

        print()
        print("Active servers:")

        for server_id in sorted(updated_servers):
            address = updated_servers[server_id]

            print(
                f"- {server_id}: {address}"
            )

        print()

    def update_role(self, candidates):
        valid_candidates = []

        for candidate in candidates:
            if candidate.startswith("candidate-"):
                valid_candidates.append(candidate)

        valid_candidates.sort()

        if len(valid_candidates) == 0:
            return

        leader_candidate = valid_candidates[0]

        leader_path = (
            f"/chat/election/{leader_candidate}"
        )

        try:
            leader_data, _ = self.zk.get(
                leader_path
            )

            leader_server = (
                leader_data.decode("utf-8")
            )

        except Exception:
            return

        if self.candidate_name == leader_candidate:
            new_role = "LEADER"
        else:
            new_role = "FOLLOWER"

        with self.state_lock:
            old_role = self.current_role

            self.current_role = new_role
            self.current_leader_id = leader_server

            if new_role == "LEADER":
                highest_sequence = 0

                for chat_message in self.chat_history:
                    sequence = (
                        chat_message["sequence"]
                    )

                    if sequence > highest_sequence:
                        highest_sequence = sequence

                self.next_sequence = (
                    highest_sequence + 1
                )

        if old_role != new_role:
            print()
            print("=" * 50)
            print(
                f"{self.server_id} is now {new_role}"
            )
            print(
                f"Current leader: {leader_server}"
            )

            if new_role == "LEADER":
                print(
                    f"Next global sequence: "
                    f"{self.next_sequence}"
                )

            print("=" * 50)
            print()

    def synchronize_state(self):
        print(
            "Waiting for cluster information..."
        )

        deadline = time.time() + 10

        while time.time() < deadline:
            with self.state_lock:
                role = self.current_role
                leader_id = self.current_leader_id

                leader_address = (
                    self.active_servers.get(
                        leader_id
                    )
                )

            if role == "LEADER":
                print(
                    f"{self.server_id} is the leader. "
                    "No state synchronization is required."
                )

                return

            if (
                role == "FOLLOWER"
                and leader_id is not None
                and leader_address is not None
            ):
                print(
                    f"Requesting chat history from "
                    f"{leader_id}..."
                )

                request = {
                    "type": "GET_HISTORY"
                }

                response = (
                    self.send_internal_request(
                        leader_address,
                        request
                    )
                )

                if response.get("ok"):
                    received_history = (
                        response.get(
                            "history",
                            []
                        )
                    )

                    self.merge_history(
                        received_history
                    )

                    with self.state_lock:
                        history_copy = []

                        for chat_message in (
                            self.chat_history
                        ):
                            history_copy.append(
                                dict(chat_message)
                            )

                        next_sequence = (
                            self.next_sequence
                        )

                    print()
                    print("=" * 50)
                    print(
                        f"{self.server_id} synchronized "
                        f"{len(history_copy)} messages"
                    )
                    print(
                        f"Next global sequence: "
                        f"{next_sequence}"
                    )

                    for chat_message in history_copy:
                        print(
                            f"[RECOVERED "
                            f"#{chat_message['sequence']}] "
                            f"{chat_message['username']}: "
                            f"{chat_message['message']}"
                        )

                    print("=" * 50)
                    print()

                    return

                print(
                    "Synchronization attempt failed. "
                    "Trying again..."
                )

            time.sleep(0.5)

        raise RuntimeError(
            "Could not synchronize with the cluster."
        )

    def merge_history(self, received_history):
        with self.state_lock:
            messages_by_sequence = {}

            for chat_message in self.chat_history:
                sequence = (
                    chat_message["sequence"]
                )

                messages_by_sequence[sequence] = (
                    dict(chat_message)
                )

            for chat_message in received_history:
                sequence = (
                    chat_message["sequence"]
                )

                messages_by_sequence[sequence] = (
                    dict(chat_message)
                )

            merged_history = list(
                messages_by_sequence.values()
            )

            merged_history.sort(
                key=message_sequence
            )

            self.chat_history = merged_history

            highest_sequence = 0

            for chat_message in merged_history:
                sequence = (
                    chat_message["sequence"]
                )

                if sequence > highest_sequence:
                    highest_sequence = sequence

            calculated_next_sequence = (
                highest_sequence + 1
            )

            if (
                calculated_next_sequence
                > self.next_sequence
            ):
                self.next_sequence = (
                    calculated_next_sequence
                )

    def handle_connection(
        self,
        connection_socket,
        connection_address
    ):
        username = None

        try:
            welcome = {
                "type": "WELCOME",
                "server_id": self.server_id,
                "role": self.current_role
            }

            self.send_json(
                connection_socket,
                welcome
            )

            buffer = ""

            while not self.stop_event.is_set():
                data = connection_socket.recv(4096)

                if not data:
                    break

                buffer += data.decode("utf-8")

                while "\n" in buffer:
                    line, buffer = buffer.split(
                        "\n",
                        1
                    )

                    line = line.strip()

                    if not line:
                        continue

                    try:
                        request = json.loads(line)

                    except json.JSONDecodeError:
                        self.send_json(
                            connection_socket,
                            {
                                "type": "ERROR",
                                "message": (
                                    "Invalid JSON message"
                                )
                            }
                        )

                        continue

                    request_type = request.get(
                        "type"
                    )

                    internal_types = {
                        "FORWARD",
                        "REPLICATE",
                        "GET_HISTORY"
                    }

                    if request_type in internal_types:
                        response = (
                            self.handle_internal_message(
                                request
                            )
                        )

                        self.send_json(
                            connection_socket,
                            response
                        )

                        return

                    if request_type == "JOIN":
                        requested_username = (
                            request.get(
                                "username",
                                ""
                            ).strip()
                        )

                        if not requested_username:
                            self.send_json(
                                connection_socket,
                                {
                                    "type": "ERROR",
                                    "message": (
                                        "Username is required"
                                    )
                                }
                            )

                            continue

                        username = requested_username

                        with self.clients_lock:
                            self.connected_clients[
                                connection_socket
                            ] = username

                        print(
                            f"Client {username} connected "
                            f"to {self.server_id} "
                            f"from {connection_address}"
                        )

                        self.send_json(
                            connection_socket,
                            {
                                "type": "INFO",
                                "message": (
                                    f"Joined chat through "
                                    f"{self.server_id}"
                                )
                            }
                        )

                        continue

                    if request_type == "CHAT_SUBMIT":
                        if username is None:
                            self.send_json(
                                connection_socket,
                                {
                                    "type": "ERROR",
                                    "message": (
                                        "Join the chat before "
                                        "sending messages"
                                    )
                                }
                            )

                            continue

                        message = request.get(
                            "message",
                            ""
                        ).strip()

                        if not message:
                            self.send_json(
                                connection_socket,
                                {
                                    "type": "ERROR",
                                    "message": (
                                        "Message cannot be empty"
                                    )
                                }
                            )

                            continue

                        self.process_client_message(
                            connection_socket,
                            username,
                            message
                        )

                        continue

                    if request_type == "EXIT":
                        self.send_json(
                            connection_socket,
                            {
                                "type": "INFO",
                                "message": (
                                    "Disconnected from chat"
                                )
                            }
                        )

                        return

                    self.send_json(
                        connection_socket,
                        {
                            "type": "ERROR",
                            "message": (
                                "Unknown request type"
                            )
                        }
                    )

        except ConnectionResetError:
            pass

        except Exception as error:
            print(
                f"Connection error from "
                f"{connection_address}: {error}"
            )

        finally:
            with self.clients_lock:
                removed_username = (
                    self.connected_clients.pop(
                        connection_socket,
                        None
                    )
                )

            try:
                connection_socket.close()

            except Exception:
                pass

            if removed_username is not None:
                print(
                    f"Client {removed_username} "
                    f"disconnected from "
                    f"{self.server_id}"
                )

    def process_client_message(
        self,
        client_socket,
        username,
        message
    ):
        print(
            f"[CLIENT MESSAGE] "
            f"{username}: {message}"
        )

        with self.state_lock:
            role = self.current_role

        if role == "LEADER":
            result = self.order_message(
                username,
                message
            )

        else:
            result = self.forward_to_leader(
                username,
                message
            )

        if not result.get("ok"):
            self.send_json(
                client_socket,
                {
                    "type": "ERROR",
                    "message": result.get(
                        "error",
                        "Message could not be delivered"
                    )
                }
            )

    def handle_internal_message(self, request):
        request_type = request.get("type")

        if request_type == "GET_HISTORY":
            with self.state_lock:
                history_copy = []

                for chat_message in (
                    self.chat_history
                ):
                    history_copy.append(
                        dict(chat_message)
                    )

            return {
                "ok": True,
                "history": history_copy
            }

        if request_type == "FORWARD":
            with self.state_lock:
                role = self.current_role

            if role != "LEADER":
                return {
                    "ok": False,
                    "error": (
                        "This server is not the leader"
                    )
                }

            username = request.get(
                "username",
                ""
            )

            message = request.get(
                "message",
                ""
            )

            return self.order_message(
                username,
                message
            )

        if request_type == "REPLICATE":
            replicated_message = {
                "sequence": request["sequence"],
                "username": request["username"],
                "message": request["message"]
            }

            self.store_replicated_message(
                replicated_message
            )

            return {
                "ok": True
            }

        return {
            "ok": False,
            "error": "Unknown internal request"
        }

    def order_message(
        self,
        username,
        message
    ):
        # Only one thread at a time may order and replicate
        # messages. This keeps the global order consistent.
        with self.ordering_lock:
            with self.state_lock:
                if self.current_role != "LEADER":
                    return {
                        "ok": False,
                        "error": (
                            "Leadership changed. "
                            "Please send the message again."
                        )
                    }

                sequence = self.next_sequence
                self.next_sequence += 1

                ordered_message = {
                    "sequence": sequence,
                    "username": username,
                    "message": message
                }

                self.chat_history.append(
                    ordered_message
                )

            print()
            print(
                f"[ORDERED #{sequence}] "
                f"{username}: {message}"
            )

            self.broadcast_to_local_clients(
                ordered_message
            )

            self.replicate_message(
                ordered_message
            )

            return {
                "ok": True,
                "sequence": sequence
            }

    def store_replicated_message(
        self,
        replicated_message
    ):
        sequence = (
            replicated_message["sequence"]
        )

        should_broadcast = False

        with self.state_lock:
            already_exists = False

            for chat_message in self.chat_history:
                if (
                    chat_message["sequence"]
                    == sequence
                ):
                    already_exists = True
                    break

            if not already_exists:
                self.chat_history.append(
                    dict(replicated_message)
                )

                self.chat_history.sort(
                    key=message_sequence
                )

                if sequence >= self.next_sequence:
                    self.next_sequence = sequence + 1

                should_broadcast = True

        if should_broadcast:
            print(
                f"[REPLICATED #{sequence}] "
                f"{replicated_message['username']}: "
                f"{replicated_message['message']}"
            )

            self.broadcast_to_local_clients(
                replicated_message
            )

    def broadcast_to_local_clients(
        self,
        chat_message
    ):
        broadcast_data = {
            "type": "CHAT",
            "sequence": chat_message["sequence"],
            "username": chat_message["username"],
            "message": chat_message["message"]
        }

        with self.clients_lock:
            client_sockets = list(
                self.connected_clients.keys()
            )

        disconnected_clients = []

        for client_socket in client_sockets:
            try:
                self.send_json(
                    client_socket,
                    broadcast_data
                )

            except Exception:
                disconnected_clients.append(
                    client_socket
                )

        if disconnected_clients:
            with self.clients_lock:
                for client_socket in (
                    disconnected_clients
                ):
                    self.connected_clients.pop(
                        client_socket,
                        None
                    )

                    try:
                        client_socket.close()

                    except Exception:
                        pass

    def replicate_message(
        self,
        ordered_message
    ):
        with self.state_lock:
            servers_copy = dict(
                self.active_servers
            )

        for server_id in sorted(servers_copy):
            if server_id == self.server_id:
                continue

            address = servers_copy[server_id]

            request = {
                "type": "REPLICATE",
                "sequence": (
                    ordered_message["sequence"]
                ),
                "username": (
                    ordered_message["username"]
                ),
                "message": (
                    ordered_message["message"]
                )
            }

            response = (
                self.send_internal_request(
                    address,
                    request
                )
            )

            if response.get("ok"):
                print(
                    f"Replicated "
                    f"#{ordered_message['sequence']} "
                    f"to {server_id}"
                )

            else:
                print(
                    f"Could not replicate to "
                    f"{server_id}: "
                    f"{response.get('error', 'unknown error')}"
                )

    def forward_to_leader(
        self,
        username,
        message
    ):
        last_error = (
            "Leader is not available"
        )

        for attempt in range(3):
            with self.state_lock:
                role = self.current_role
                leader_id = (
                    self.current_leader_id
                )

                leader_address = (
                    self.active_servers.get(
                        leader_id
                    )
                )

            if role == "LEADER":
                return self.order_message(
                    username,
                    message
                )

            if (
                leader_id is None
                or leader_address is None
            ):
                last_error = (
                    "Leader address was not found"
                )

                time.sleep(0.5)
                continue

            print(
                f"Forwarding message to "
                f"{leader_id}..."
            )

            request = {
                "type": "FORWARD",
                "username": username,
                "message": message
            }

            response = (
                self.send_internal_request(
                    leader_address,
                    request
                )
            )

            if response.get("ok"):
                return response

            last_error = response.get(
                "error",
                "Forwarding failed"
            )

            time.sleep(0.5)

        return {
            "ok": False,
            "error": last_error
        }

    def send_internal_request(
        self,
        server_address,
        request
    ):
        internal_socket = None

        try:
            host, port_text = (
                server_address.rsplit(
                    ":",
                    1
                )
            )

            port = int(port_text)

            internal_socket = socket.socket(
                socket.AF_INET,
                socket.SOCK_STREAM
            )

            internal_socket.settimeout(5)

            internal_socket.connect(
                (host, port)
            )

            # Ignore the WELCOME message
            welcome = self.receive_json(
                internal_socket
            )

            if welcome is None:
                return {
                    "ok": False,
                    "error": (
                        "No welcome response "
                        "from server"
                    )
                }

            self.send_json(
                internal_socket,
                request
            )

            response = self.receive_json(
                internal_socket
            )

            if response is None:
                return {
                    "ok": False,
                    "error": "Empty server response"
                }

            return response

        except Exception as error:
            return {
                "ok": False,
                "error": str(error)
            }

        finally:
            if internal_socket is not None:
                try:
                    internal_socket.close()

                except Exception:
                    pass

    def send_json(
        self,
        connection_socket,
        data
    ):
        message = json.dumps(
            data,
            ensure_ascii=False
        ) + "\n"

        connection_socket.sendall(
            message.encode("utf-8")
        )

    def receive_json(
        self,
        connection_socket
    ):
        received_data = ""

        while "\n" not in received_data:
            data = connection_socket.recv(4096)

            if not data:
                break

            received_data += data.decode(
                "utf-8"
            )

        if "\n" not in received_data:
            return None

        line, unused_data = (
            received_data.split(
                "\n",
                1
            )
        )

        return json.loads(line)

    def disconnect(self):
        self.stop_event.set()

        if self.server_socket is not None:
            try:
                self.server_socket.close()

            except Exception:
                pass

        with self.clients_lock:
            client_sockets = list(
                self.connected_clients.keys()
            )

            self.connected_clients.clear()

        for client_socket in client_sockets:
            try:
                client_socket.close()

            except Exception:
                pass

        try:
            self.zk.stop()
            self.zk.close()

        except Exception:
            pass

        print(
            f"{self.server_id} disconnected."
        )


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Distributed chat server node"
        )
    )

    parser.add_argument(
        "port",
        type=int,
        help="Port number of the server"
    )

    arguments = parser.parse_args()

    server = DistributedServer(
        arguments.port
    )

    server.start()


if __name__ == "__main__":
    main()