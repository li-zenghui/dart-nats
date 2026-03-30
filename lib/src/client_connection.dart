part of 'client.dart';

class _TransportState {
  WebSocketChannel? wsChannel;
  StreamSubscription? wsSubscription;

  Socket? tcpSocket;
  StreamSubscription<List<int>>? tcpSubscription;

  SecureSocket? secureSocket;
  StreamSubscription<List<int>>? secureSubscription;

  bool get hasConnection =>
      wsChannel != null || secureSocket != null || tcpSocket != null;

  bool canWrite(Status status, {bool allowPreConnected = false}) {
    if (status == Status.closed || status == Status.disconnected) {
      if (!allowPreConnected) {
        return false;
      }
    }
    return hasConnection;
  }

  void writeLine(String str) {
    final bytes = utf8.encode('$str\r\n');

    if (wsChannel != null) {
      wsChannel!.sink.add(bytes);
      return;
    }

    if (secureSocket != null) {
      secureSocket!.add(bytes);
      return;
    }

    if (tcpSocket != null) {
      tcpSocket!.add(bytes);
      return;
    }

    throw NatsException('no connection');
  }

  void writePayload(List<int> payload) {
    final crlf = utf8.encode('\r\n');

    if (wsChannel != null) {
      wsChannel!.sink.add(payload);
      wsChannel!.sink.add(crlf);
      return;
    }

    if (secureSocket != null) {
      secureSocket!.add(payload);
      secureSocket!.add(crlf);
      return;
    }

    if (tcpSocket != null) {
      tcpSocket!.add(payload);
      tcpSocket!.add(crlf);
      return;
    }

    throw NatsException('no connection');
  }

  Future<void> close() async {
    await wsSubscription?.cancel();
    wsSubscription = null;

    await tcpSubscription?.cancel();
    tcpSubscription = null;

    await secureSubscription?.cancel();
    secureSubscription = null;

    await wsChannel?.sink.close();
    wsChannel = null;

    await secureSocket?.close();
    secureSocket = null;

    await tcpSocket?.close();
    tcpSocket = null;
  }

  void teardown() {
    unawaited(wsSubscription?.cancel());
    wsSubscription = null;

    unawaited(tcpSubscription?.cancel());
    tcpSubscription = null;

    unawaited(secureSubscription?.cancel());
    secureSubscription = null;

    wsChannel = null;
    secureSocket = null;
    tcpSocket = null;
  }
}
