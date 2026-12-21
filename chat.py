import argparse
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import timezone
from queue import Queue
from threading import Event, Thread

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

from chat_pb2 import Message
from chat_pb2_grpc import ChatServicer, ChatStub, add_ChatServicer_to_server

# messages waiting to be sent; None means "end of chat"
type Outbox = Queue[Message | None]


def make_message(sender: str, text: str) -> Message:
    sent_at = Timestamp()
    sent_at.GetCurrentTime()
    return Message(sender=sender, sent_at=sent_at, text=text)


def render(message: Message) -> str:
    sent_at = message.sent_at.ToDatetime(timezone.utc).astimezone()
    return f"[{sent_at:%Y-%m-%d %H:%M:%S}] {message.sender}: {message.text}"


def read_input(name: str, outbox: Outbox) -> None:
    # not input(): blocked in a background thread, it would hang the process on exit
    for line in sys.stdin:
        outbox.put(make_message(name, line.rstrip("\n")))
    outbox.put(None)


def outgoing(outbox: Outbox) -> Iterator[Message]:
    while (message := outbox.get()) is not None:
        yield message


def print_incoming(messages: Iterator[Message], outbox: Outbox) -> None:
    try:
        for message in messages:
            print(render(message))
        print("* chat ended")
    except grpc.RpcError:
        print("* connection lost")
    # the peer is gone, so stop sending too
    outbox.put(None)


class ChatService(ChatServicer):
    def __init__(self, outbox: Outbox) -> None:
        self.outbox = outbox
        self.finished = Event()

    def Connect(self, request_iterator: Iterator[Message], context: grpc.ServicerContext) -> Iterator[Message]:
        def receive() -> None:
            print_incoming(request_iterator, self.outbox)
            self.finished.set()

        Thread(target=receive, daemon=True).start()
        return outgoing(self.outbox)


def run_server(port: int, outbox: Outbox) -> None:
    service = ChatService(outbox)
    # one chat at a time: grpc itself rejects a second peer
    server = grpc.server(ThreadPoolExecutor(), maximum_concurrent_rpcs=1)
    add_ChatServicer_to_server(service, server)
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    print(f"* listening on port {port}")
    try:
        service.finished.wait()
    finally:
        # let the last messages go out, then cancel whatever is left
        server.stop(grace=1).wait()


def run_client(host: str, port: int, outbox: Outbox) -> None:
    # peer-to-peer means a direct connection, so ignore http_proxy settings
    options = [("grpc.enable_http_proxy", 0)]
    with grpc.insecure_channel(f"{host}:{port}", options=options) as channel:
        print(f"* connecting to {host}:{port}")
        print_incoming(ChatStub(channel).Connect(outgoing(outbox)), outbox)


def main() -> None:
    parser = argparse.ArgumentParser(description="peer-to-peer grpc chat")
    parser.add_argument("name", help="your user name")
    parser.add_argument("--peer", help="peer host to connect to; omit to wait for a connection")
    parser.add_argument("--port", type=int, default=50051, help="peer port, or port to listen on")
    args = parser.parse_args()

    outbox: Outbox = Queue()
    Thread(target=read_input, args=(args.name, outbox), daemon=True).start()
    try:
        if args.peer is None:
            run_server(args.port, outbox)
        else:
            run_client(args.peer, args.port, outbox)
    except KeyboardInterrupt:
        print("* bye")


if __name__ == "__main__":
    main()
