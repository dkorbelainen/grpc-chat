# gRPC-чат

Консольный peer-to-peer чат на двоих. (Python 3.12+).

## Установка

```
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Запуск

Сервер, ждет подключения:

```
python chat.py alice --port 50051
```

Клиент, подключается к собеседнику:

```
python chat.py bob --peer localhost --port 50051
```

Enter отправляет сообщение, Ctrl+D завершает чат у обоих.

## Устройство

Стороны обмениваются сообщениями через один двунаправленный поток `Chat.Connect` из `chat.proto`. Режимы отличаются только тем, кто открывает соединение.

`chat_pb2.py` и `chat_pb2_grpc.py` сгенерированы из `chat.proto`:

```
pip install grpcio-tools
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. chat.proto
```
