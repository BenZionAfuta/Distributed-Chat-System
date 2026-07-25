import argparse
import json
import socket
import threading


def send_json(client_socket, data):
    message = json.dumps(
        data,
        ensure_ascii=False
    ) + "\n"

    client_socket.sendall(
        message.encode("utf-8")
    )


def listen_to_server(
    client_socket,
    stop_event
):
    buffer = ""

    try:
        while not stop_event.is_set():
            data = client_socket.recv(4096)

            if not data:
                print()
                print("The server closed the connection.")
                stop_event.set()
                break

            buffer += data.decode("utf-8")

            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                line = line.strip()

                if not line:
                    continue

                try:
                    response = json.loads(line)

                except json.JSONDecodeError:
                    print(f"\nServer: {line}")
                    continue

                response_type = response.get("type")

                if response_type == "WELCOME":
                    print(
                        f"Connected to "
                        f"{response.get('server_id')} "
                        f"({response.get('role')})"
                    )

                elif response_type == "INFO":
                    print(
                        f"\n[INFO] "
                        f"{response.get('message')}"
                    )

                elif response_type == "ERROR":
                    print(
                        f"\n[ERROR] "
                        f"{response.get('message')}"
                    )

                elif response_type == "CHAT":
                    print()
                    print(
                        f"[#{response.get('sequence')}] "
                        f"{response.get('username')}: "
                        f"{response.get('message')}"
                    )

                else:
                    print(f"\nServer response: {response}")

    except OSError:
        if not stop_event.is_set():
            print()
            print("Connection to the server was lost.")

        stop_event.set()


def start_client(port, username):
    client_socket = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    )

    stop_event = threading.Event()

    try:
        print(
            f"Connecting to server "
            f"on port {port}..."
        )

        client_socket.connect(
            ("127.0.0.1", port)
        )

        listener_thread = threading.Thread(
            target=listen_to_server,
            args=(
                client_socket,
                stop_event
            ),
            daemon=True
        )

        listener_thread.start()

        send_json(
            client_socket,
            {
                "type": "JOIN",
                "username": username
            }
        )

        print("Write a message and press Enter.")
        print("Write exit to disconnect.")
        print()

        while not stop_event.is_set():
            message = input(f"{username}> ").strip()

            if not message:
                continue

            if message.lower() == "exit":
                send_json(
                    client_socket,
                    {
                        "type": "EXIT"
                    }
                )

                stop_event.set()
                break

            send_json(
                client_socket,
                {
                    "type": "CHAT_SUBMIT",
                    "message": message
                }
            )

    except ConnectionRefusedError:
        print(
            f"Could not connect to port {port}. "
            "Make sure the server is running."
        )

    except KeyboardInterrupt:
        stop_event.set()

    except Exception as error:
        print("Client error:")
        print(error)

    finally:
        stop_event.set()

        try:
            client_socket.shutdown(
                socket.SHUT_RDWR
            )

        except Exception:
            pass

        client_socket.close()
        print("Client closed.")


def main():
    parser = argparse.ArgumentParser(
        description="Distributed chat client"
    )

    parser.add_argument(
        "port",
        type=int,
        help="Server port"
    )

    parser.add_argument(
        "username",
        help="Chat username"
    )

    arguments = parser.parse_args()

    start_client(
        arguments.port,
        arguments.username
    )


if __name__ == "__main__":
    main()