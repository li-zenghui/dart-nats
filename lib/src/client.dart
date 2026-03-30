import 'dart:async';
import 'dart:collection';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:mutex/mutex.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

import 'common.dart';
import 'inbox.dart';
import 'message.dart';
import 'nkeys.dart';
import 'subscription.dart';

part 'client_connection.dart';
part 'client_protocol_parser.dart';
part 'client_request_mux.dart';

///status of the nats client
enum Status {
  /// disconnected or not connected
  disconnected,

  /// tlsHandshake
  tlsHandshake,

  /// channel layer connect wait for info connect handshake
  infoHandshake,

  ///connected to server ready
  connected,

  ///already close by close or server
  closed,

  ///automatic reconnection to server
  reconnecting,

  ///connecting by connect() method
  connecting,
}

enum _ClientStatus {
  init,
  used,
  closed,
}

class _Pub {
  final String subject;
  final Uint8List data;
  final String? replyTo;
  final Header? header;

  _Pub(this.subject, this.data, this.replyTo, this.header);
}

///NATS client
class Client {
  _ClientStatus _clientStatus = _ClientStatus.init;

  final _transport = _TransportState();
  final _protocolBuffer = _ProtocolBuffer();
  final _requestMux = _RequestMux(() => Nuid().next());

  bool _tlsRequired = false;

  final _statusController = StreamController<Status>.broadcast();
  final _errorController = StreamController<NatsException>.broadcast();

  var _status = Status.disconnected;

  /// true if connected
  bool get connected => _status == Status.connected;

  ///status of the client
  Status get status => _status;

  /// Stream status for status update
  Stream<Status> get statusStream => _statusController.stream;

  /// Stream for server/protocol errors
  Stream<NatsException> get errorStream => _errorController.stream;

  /// Error handler for websocket errors
  Function(dynamic) wsErrorHandler = (e) {
    throw NatsException('listen ws error: $e');
  };

  /// accept bad certificate NOT recomend to use in production
  bool acceptBadCert = false;

  ///SecurityContext
  SecurityContext? securityContext;

  var _connectOption = ConnectOption();

  bool _retry = false;
  int _retryInterval = 10;
  int _retryCount = 3;
  int _timeout = 5;
  Uri? _lastUri;

  bool _reconnectLoopRunning = false;
  bool _closeRequested = false;
  bool _handshakeDone = false;

  final _ioMutex = Mutex();
  final _incomingMutex = Mutex();

  final _ackWaiters = Queue<Completer<bool>>();
  final _pongWaiters = Queue<Completer<void>>();

  Completer<void>? _handshakeCompleter;

  NatsException? _lastServerError;

  Info _info = Info();

  ///server info
  Info? get info => _info;

  Nkeys? _nkeys;

  /// Nkeys seed
  String? get seed => _nkeys?.seed;
  set seed(String? newseed) {
    if (newseed == null) {
      _nkeys = null;
      return;
    }
    _nkeys = Nkeys.fromSeed(newseed);
  }

  final _jsonDecoder = <Type, dynamic Function(String)>{};

  /// add json decoder for type <T>
  void registerJsonDecoder<T>(T Function(String) f) {
    if (T == dynamic) {
      throw NatsException('can not register dynamic type');
    }
    _jsonDecoder[T] = f;
  }

  final _subs = <int, Subscription>{};
  int _ssid = 0;

  final _pubBuffer = <_Pub>[];

  ///default buffer action for pub
  bool defaultPubBuffer = true;

  /// max buffered publish commands while disconnected
  int maxBufferedPublishes = 1024;

  var _inboxPrefix = '_INBOX';

  /// Set Inbox prefix (default '_INBOX').
  ///
  /// Can only be changed before connecting.
  set inboxPrefix(String i) {
    if (_clientStatus == _ClientStatus.used) {
      throw NatsException('inbox prefix can not change when connection in use');
    }
    _inboxPrefix = i;
  }

  /// Get Inbox prefix (default '_INBOX').
  String get inboxPrefix => _inboxPrefix;

  Future _sign() async {
    if (_info.nonce != null && _nkeys != null) {
      final sig = _nkeys?.sign(utf8.encode(_info.nonce!));
      _connectOption.sig = base64.encode(sig!);
    }
  }

  ///NATS Client Constructor
  Client();

  bool _canWrite({bool allowPreConnected = false}) {
    return _transport.canWrite(status, allowPreConnected: allowPreConnected);
  }

  void _writeLineUnsafe(String str) {
    _transport.writeLine(str);
  }

  void _writePayloadUnsafe(List<int> payload) {
    _transport.writePayload(payload);
  }

  Future<bool> _sendLine(
    String line, {
    bool expectAck = false,
    bool allowPreConnected = false,
    Duration? ackTimeout,
  }) async {
    return _ioMutex.protect(() async {
      if (!_canWrite(allowPreConnected: allowPreConnected)) {
        return false;
      }

      Completer<bool>? ack;
      if (expectAck) {
        ack = Completer<bool>();
        _ackWaiters.addLast(ack);
      }

      _writeLineUnsafe(line);

      if (!expectAck) {
        return true;
      }

      try {
        return await ack!.future.timeout(
          ackTimeout ?? Duration(seconds: _timeout),
          onTimeout: () {
            _ackWaiters.remove(ack);
            return false;
          },
        );
      } catch (_) {
        return false;
      }
    });
  }

  Future<void> _sendPingAndWait() async {
    final pong = Completer<void>();
    await _ioMutex.protect(() async {
      if (!_canWrite(allowPreConnected: true)) {
        throw NatsException('no connection');
      }
      _pongWaiters.addLast(pong);
      _writeLineUnsafe('ping');
    });

    await pong.future.timeout(Duration(seconds: _timeout));
  }

  void _onTransportData(dynamic event) {
    final List<int> chunk;
    if (event is String) {
      chunk = utf8.encode(event);
    } else {
      chunk = List<int>.from(event as List<int>);
    }
    unawaited(_incomingMutex.protect(() async {
      _protocolBuffer.addChunk(chunk);

      while (_protocolBuffer.canProcessNextOp()) {
        final op = _protocolBuffer.popNextOp();
        if (op == null) {
          break;
        }
        try {
          await _processOp(op);
        } catch (e) {
          _emitError(NatsException('protocol error: $e'));
        }
      }
    }));
  }

  void _onTransportDone() {
    _handleDisconnected();
  }

  void _onTransportError(dynamic error) {
    _emitError(NatsException('transport error: $error'));
    try {
      wsErrorHandler(error);
    } catch (_) {
      // keep default behavior compatible while still handling disconnect
    }
    _handleDisconnected();
  }

  void _teardownTransportRefs() {
    _transport.teardown();
    _handshakeDone = false;
  }

  Future<void> _closeTransport() async {
    await _transport.close();
    _handshakeDone = false;
  }

  void _completeAllAckWaiters(bool ok) {
    while (_ackWaiters.isNotEmpty) {
      final c = _ackWaiters.removeFirst();
      if (!c.isCompleted) {
        c.complete(ok);
      }
    }
  }

  void _completeAllPongWaitersWithError(Object error) {
    while (_pongWaiters.isNotEmpty) {
      final c = _pongWaiters.removeFirst();
      if (!c.isCompleted) {
        c.completeError(error);
      }
    }
  }

  void _failPendingRequests(Object error) {
    _requestMux.failAll(error);
  }

  void _handleDisconnected() {
    if (_closeRequested || status == Status.closed) {
      return;
    }

    _teardownTransportRefs();
    _completeAllAckWaiters(false);
    _completeAllPongWaitersWithError(NatsException('connection closed'));
    if (_handshakeCompleter != null && !_handshakeCompleter!.isCompleted) {
      _handshakeCompleter!.completeError(NatsException('connection closed'));
    }
    _handshakeCompleter = null;

    _setStatus(Status.disconnected);

    _failPendingRequests(NatsException('request cancelled: disconnected'));

    if (_retry && _lastUri != null) {
      // Intentionally run reconnect loop in the background so stream handlers
      // don't block on reconnect attempts.
      _startReconnectLoop();
    }

    _protocolBuffer.clear();
  }

  Future<bool> _openTransport(Uri uri, {int timeout = 5}) async {
    try {
      if (uri.scheme.isEmpty) {
        throw NatsException('No scheme in uri');
      }

      _tlsRequired = uri.scheme == 'tls';
      _handshakeDone = false;
      _handshakeCompleter = Completer<void>();

      switch (uri.scheme) {
        case 'wss':
        case 'ws':
          try {
            _transport.wsChannel = WebSocketChannel.connect(uri);
            await _transport.wsChannel!.ready;
          } catch (_) {
            return false;
          }

          _setStatus(Status.infoHandshake);
          _transport.wsSubscription = _transport.wsChannel!.stream.listen(
            _onTransportData,
            onDone: _onTransportDone,
            onError: _onTransportError,
            cancelOnError: true,
          );
          break;

        case 'nats':
        case 'tls':
          var port = uri.port;
          if (port == 0) {
            port = uri.scheme == 'tls' ? 4443 : 4222;
          }

          _transport.tcpSocket = await Socket.connect(
            uri.host,
            port,
            timeout: Duration(seconds: timeout),
          );

          _setStatus(Status.infoHandshake);
          _transport.tcpSubscription = _transport.tcpSocket!.listen(
            (event) {
              if (_transport.secureSocket == null) {
                _onTransportData(event);
              }
            },
            onDone: _onTransportDone,
            onError: _onTransportError,
            cancelOnError: true,
          );
          break;

        default:
          throw NatsException('schema ${uri.scheme} not support');
      }

      await _handshakeCompleter!.future.timeout(
        Duration(seconds: timeout),
        onTimeout: () => throw TimeoutException('handshake timeout'),
      );

      return true;
    } catch (e) {
      _teardownTransportRefs();
      return false;
    }
  }

  Future<void> _startReconnectLoop() async {
    if (_reconnectLoopRunning || _lastUri == null) {
      return;
    }
    _reconnectLoopRunning = true;

    var attempt = 0;
    while (!_closeRequested && _retry) {
      if (_retryCount != -1 && attempt >= _retryCount) {
        _reconnectLoopRunning = false;
        _emitError(NatsException('can not reconnect ${_lastUri.toString()}'));
        _setStatus(Status.disconnected);
        return;
      }

      _setStatus(Status.reconnecting);

      final ok = await _openTransport(
        _lastUri!,
        timeout: _timeout,
      );

      if (ok) {
        _reconnectLoopRunning = false;
        return;
      }

      attempt++;
      await Future.delayed(Duration(seconds: _retryInterval));
    }

    _reconnectLoopRunning = false;
  }

  /// Connect to NATS server
  Future connect(
    Uri uri, {
    ConnectOption? connectOption,
    int timeout = 5,
    bool retry = true,
    int retryInterval = 10,
    int retryCount = 3,
    SecurityContext? securityContext,
  }) async {
    if (_clientStatus == _ClientStatus.used && status != Status.closed) {
      throw NatsException('client in use. must close before call connect');
    }
    if (status != Status.disconnected && status != Status.closed) {
      throw NatsException('status not disconnected and not closed');
    }

    _clientStatus = _ClientStatus.used;
    _closeRequested = false;
    this.securityContext = securityContext;

    _retry = retry;
    _retryInterval = retryInterval;
    _retryCount = retryCount;
    _timeout = timeout;
    _lastUri = uri;

    if (connectOption != null) {
      _connectOption = connectOption;
    }

    var attempt = 0;
    while (true) {
      _setStatus(attempt == 0 ? Status.connecting : Status.reconnecting);

      final ok = await _openTransport(uri, timeout: timeout);
      if (ok) {
        return;
      }

      attempt++;
      if (!retry) {
        _clientStatus = _ClientStatus.closed;
        throw NatsException('can not connect ${uri.toString()}');
      }
      if (retryCount != -1 && attempt >= retryCount) {
        _clientStatus = _ClientStatus.closed;
        throw NatsException('can not connect ${uri.toString()}');
      }

      await Future.delayed(Duration(seconds: retryInterval));
    }
  }

  void _resubscribeAll() {
    _subs.forEach((sid, sub) {
      _sendSub(sub.subject, sid, queueGroup: sub.queueGroup);
    });
  }

  Future<void> _flushPubBuffer() async {
    if (_pubBuffer.isEmpty) {
      return;
    }

    final buffered = List<_Pub>.from(_pubBuffer);
    _pubBuffer.clear();

    for (var i = 0; i < buffered.length; i++) {
      if (!connected) {
        _pubBuffer.insertAll(0, buffered.sublist(i));
        break;
      }

      final p = buffered[i];
      final ok = await _publishNow(
        p.subject,
        p.data,
        replyTo: p.replyTo,
        header: p.header,
      );

      if (!ok) {
        _pubBuffer.insertAll(0, buffered.sublist(i));
        break;
      }
    }
  }

  void _emitError(NatsException err) {
    _lastServerError = err;
    if (!_errorController.isClosed) {
      _errorController.add(err);
    }
  }

  Future<void> _processOp(_ParsedOp parsed) async {
    switch (parsed.op) {
      case 'msg':
        _processMsg(parsed.rawLine);
        break;
      case 'hmsg':
        _processHMsg(parsed.rawLine);
        break;
      case 'info':
        await _processInfo(parsed.data);
        break;
      case 'ping':
        await _sendLine('pong', allowPreConnected: true);
        break;
      case '-err':
        final serverErr = parsed.data
            .replaceAll(RegExp(r"^'+|'+$"), '')
            .replaceAll(RegExp(r'^"+|"+$'), '');
        _emitError(
            NatsException(serverErr.isEmpty ? 'server error' : serverErr));

        if (_ackWaiters.isNotEmpty) {
          final w = _ackWaiters.removeFirst();
          if (!w.isCompleted) {
            w.complete(false);
          }
        }

        if (!_handshakeDone && _handshakeCompleter != null) {
          if (!_handshakeCompleter!.isCompleted) {
            _handshakeCompleter!.completeError(
              NatsException(serverErr.isEmpty ? 'connect rejected' : serverErr),
            );
          }
        }
        break;
      case 'pong':
        if (_pongWaiters.isNotEmpty) {
          final waiter = _pongWaiters.removeFirst();
          if (!waiter.isCompleted) {
            waiter.complete();
          }
        }
        break;
      case '+ok':
        if (_ackWaiters.isNotEmpty) {
          final waiter = _ackWaiters.removeFirst();
          if (!waiter.isCompleted) {
            waiter.complete(true);
          }
        }
        break;
    }
  }

  Future<void> _processInfo(String data) async {
    _info = Info.fromJson(jsonDecode(data));

    if (_handshakeDone) {
      return;
    }

    try {
      if (_tlsRequired && !(_info.tlsRequired ?? false)) {
        throw NatsException('require TLS but server not required');
      }

      if ((_info.tlsRequired ?? false) &&
          _transport.tcpSocket != null &&
          _transport.secureSocket == null) {
        _setStatus(Status.tlsHandshake);

        final secureSocket = await SecureSocket.secure(
          _transport.tcpSocket!,
          context: securityContext,
          onBadCertificate: (certificate) {
            if (acceptBadCert) {
              return true;
            }
            return false;
          },
        );

        await _transport.tcpSubscription?.cancel();
        _transport.tcpSubscription = null;

        _transport.secureSocket = secureSocket;
        _transport.secureSubscription = secureSocket.listen(
          _onTransportData,
          onDone: _onTransportDone,
          onError: _onTransportError,
          cancelOnError: true,
        );
      }

      await _sign();

      final connectOk = await _sendLine(
        'connect ${jsonEncode(_connectOption.toJson())}',
        expectAck: _connectOption.verbose == true,
        allowPreConnected: true,
      );

      if (!connectOk) {
        throw _lastServerError ?? NatsException('connect command rejected');
      }

      await _sendPingAndWait();

      _handshakeDone = true;
      _setStatus(Status.connected);

      _resubscribeAll();
      await _flushPubBuffer();

      if (_handshakeCompleter != null && !_handshakeCompleter!.isCompleted) {
        _handshakeCompleter!.complete();
      }
    } catch (e) {
      if (_handshakeCompleter != null && !_handshakeCompleter!.isCompleted) {
        _handshakeCompleter!.completeError(e);
      }
      rethrow;
    }
  }

  void _processMsg(String line) {
    final s = line.split(RegExp(r'\s+'));
    if (s.length < 4) {
      return;
    }

    final subject = s[1];
    final sid = int.tryParse(s[2]);
    if (sid == null) {
      return;
    }

    String? replyTo;
    late final int length;

    if (s.length == 4) {
      final l = int.tryParse(s[3]);
      if (l == null) {
        return;
      }
      length = l;
    } else {
      replyTo = s[3];
      final l = int.tryParse(s[4]);
      if (l == null) {
        return;
      }
      length = l;
    }

    final payload = _protocolBuffer.popPayload(length);
    if (payload == null) {
      return;
    }

    _subs[sid]?.add(Message(subject, sid, payload, this, replyTo: replyTo));
  }

  void _processHMsg(String line) {
    final s = line.split(RegExp(r'\s+'));
    if (s.length < 5) {
      return;
    }

    final subject = s[1];
    final sid = int.tryParse(s[2]);
    if (sid == null) {
      return;
    }

    String? replyTo;
    late final int headerLength;
    late final int length;

    if (s.length == 5) {
      final hl = int.tryParse(s[3]);
      final l = int.tryParse(s[4]);
      if (hl == null || l == null) {
        return;
      }
      headerLength = hl;
      length = l;
    } else {
      replyTo = s[3];
      final hl = int.tryParse(s[4]);
      final l = int.tryParse(s[5]);
      if (hl == null || l == null) {
        return;
      }
      headerLength = hl;
      length = l;
    }

    if (headerLength < 0 || length < headerLength) {
      return;
    }

    final full = _protocolBuffer.popPayload(length);
    if (full == null || full.length < headerLength) {
      return;
    }

    final header = Uint8List.fromList(full.sublist(0, headerLength));
    final payload = Uint8List.fromList(full.sublist(headerLength, length));

    final msg = Message(
      subject,
      sid,
      payload,
      this,
      replyTo: replyTo,
      header: Header.fromBytes(header),
    );
    _subs[sid]?.add(msg);
  }

  /// get server max payload
  int? maxPayload() => _info.maxPayload;

  ///ping server current not implement pong verification
  Future ping() async {
    await _sendPingAndWait();
  }

  void _bufferPublish(_Pub p) {
    if (_pubBuffer.length >= maxBufferedPublishes) {
      _pubBuffer.removeAt(0);
    }
    _pubBuffer.add(p);
  }

  Future<bool> _publishNow(
    String subject,
    Uint8List data, {
    String? replyTo,
    Header? header,
  }) async {
    return _ioMutex.protect(() async {
      if (!_canWrite()) {
        return false;
      }

      Completer<bool>? ack;
      if (_connectOption.verbose == true) {
        ack = Completer<bool>();
        _ackWaiters.addLast(ack);
      }

      final headerBytes = header?.toBytes();
      late final String cmd;

      if (headerBytes != null) {
        final total = headerBytes.length + data.length;
        cmd = replyTo == null
            ? 'hpub $subject ${headerBytes.length} $total'
            : 'hpub $subject $replyTo ${headerBytes.length} $total';
        _writeLineUnsafe(cmd);
        final body = Uint8List(total);
        body.setRange(0, headerBytes.length, headerBytes);
        body.setRange(headerBytes.length, total, data);
        _writePayloadUnsafe(body);
      } else {
        cmd = replyTo == null
            ? 'pub $subject ${data.length}'
            : 'pub $subject $replyTo ${data.length}';
        _writeLineUnsafe(cmd);
        _writePayloadUnsafe(data);
      }

      if (_connectOption.verbose == true) {
        try {
          return await ack!.future.timeout(
            Duration(seconds: _timeout),
            onTimeout: () {
              _ackWaiters.remove(ack);
              return false;
            },
          );
        } catch (_) {
          return false;
        }
      }

      return true;
    });
  }

  ///publish by byte (Uint8List) return true if sucess sending or buffering
  ///return false if not connect
  Future<bool> pub(
    String subject,
    Uint8List data, {
    String? replyTo,
    bool? buffer,
    Header? header,
  }) async {
    if (subject.isEmpty) {
      throw NatsException('subject is required');
    }

    buffer ??= defaultPubBuffer;

    if (!connected) {
      if (buffer) {
        _bufferPublish(_Pub(subject, data, replyTo, header));
        return true;
      }
      return false;
    }

    return _publishNow(subject, data, replyTo: replyTo, header: header);
  }

  ///publish by string
  Future<bool> pubString(
    String subject,
    String str, {
    String? replyTo,
    bool buffer = true,
    Header? header,
  }) {
    return pub(
      subject,
      Uint8List.fromList(utf8.encode(str)),
      replyTo: replyTo,
      buffer: buffer,
      header: header,
    );
  }

  T Function(String) _getJsonDecoder<T>() {
    final c = _jsonDecoder[T];
    if (c == null) {
      throw NatsException('no decoder for type $T');
    }
    return c as T Function(String);
  }

  ///subscribe to subject option with queuegroup
  Subscription<T> sub<T>(
    String subject, {
    String? queueGroup,
    T Function(String)? jsonDecoder,
  }) {
    _ssid++;

    if (T != dynamic && jsonDecoder == null) {
      jsonDecoder = _getJsonDecoder();
    }

    final s = Subscription<T>(
      _ssid,
      subject,
      this,
      queueGroup: queueGroup,
      jsonDecoder: jsonDecoder,
    );

    _subs[_ssid] = s;

    if (connected) {
      _sendSub(subject, _ssid, queueGroup: queueGroup);
    }

    return s;
  }

  void _sendSub(String? subject, int sid, {String? queueGroup}) {
    if (subject == null) {
      return;
    }

    if (queueGroup == null) {
      unawaited(_sendLine('sub $subject $sid'));
    } else {
      unawaited(_sendLine('sub $subject $queueGroup $sid'));
    }
  }

  ///unsubscribe
  bool unSub(Subscription s) {
    final sid = s.sid;

    if (_subs[sid] == null) {
      return false;
    }

    _unSub(sid);
    _subs.remove(sid);
    s.close();
    return true;
  }

  ///unsubscribe by id
  bool unSubById(int sid) {
    if (_subs[sid] == null) {
      return false;
    }
    return unSub(_subs[sid]!);
  }

  void _unSub(int sid, {String? maxMsgs}) {
    if (maxMsgs == null) {
      unawaited(_sendLine('unsub $sid'));
    } else {
      unawaited(_sendLine('unsub $sid $maxMsgs'));
    }
  }

  /// Request will send a request payload and deliver the response message,
  /// TimeoutException on timeout.
  Future<Message<T>> request<T>(
    String subj,
    Uint8List data, {
    Duration timeout = const Duration(seconds: 2),
    T Function(String)? jsonDecoder,
  }) async {
    if (!connected) {
      throw NatsException('request error: client not connected');
    }

    if (T != dynamic && jsonDecoder == null) {
      jsonDecoder = _getJsonDecoder();
    }

    await _requestMux.ensureInitialized(
      inboxPrefix: inboxPrefix,
      subscribe: (subject) => sub<dynamic>(subject),
    );

    final ticket = _requestMux.createTicket(timeout);

    final sent = await pub(
      subj,
      data,
      replyTo: ticket.inbox,
      buffer: false,
    );

    if (!sent) {
      ticket.cancel();
      throw NatsException('request error: publish failed');
    }

    late final Message resp;
    try {
      resp = await ticket.response;
    } finally {
      ticket.cancel();
    }

    return Message<T>(
      resp.subject,
      resp.sid,
      resp.byte,
      this,
      replyTo: resp.replyTo,
      header: resp.header,
      jsonDecoder: jsonDecoder,
    );
  }

  /// requestString() helper to request()
  Future<Message<T>> requestString<T>(
    String subj,
    String data, {
    Duration timeout = const Duration(seconds: 2),
    T Function(String)? jsonDecoder,
  }) {
    return request<T>(
      subj,
      Uint8List.fromList(data.codeUnits),
      timeout: timeout,
      jsonDecoder: jsonDecoder,
    );
  }

  void _setStatus(Status newStatus) {
    _status = newStatus;
    if (!_statusController.isClosed) {
      _statusController.add(newStatus);
    }
  }

  /// close connection and cancel all future retries
  Future forceClose() async {
    _retry = false;
    await close();
  }

  ///close connection to NATS server unsub to server but still keep subscription list at client
  Future close() async {
    _closeRequested = true;
    _retry = false;

    _setStatus(Status.closed);

    _completeAllAckWaiters(false);
    _completeAllPongWaitersWithError(NatsException('client closed'));
    _failPendingRequests(NatsException('client closed'));

    final requestSub = _requestMux.subscription;
    await _requestMux.dispose();
    if (requestSub != null) {
      _subs.remove(requestSub.sid);
    }

    await _closeTransport();

    _protocolBuffer.clear();
    _clientStatus = _ClientStatus.closed;
  }

  /// discontinue tcpConnect. use connect(uri) instead
  ///Backward compatible with 0.2.x version
  Future tcpConnect(
    String host, {
    int port = 4222,
    ConnectOption? connectOption,
    int timeout = 5,
    bool retry = true,
    int retryInterval = 10,
  }) {
    return connect(
      Uri(scheme: 'nats', host: host, port: port),
      retry: retry,
      retryInterval: retryInterval,
      timeout: timeout,
      connectOption: connectOption,
    );
  }

  /// close tcp connect Only for testing
  Future<void> tcpClose() async {
    await _transport.tcpSocket?.close();
    _teardownTransportRefs();
    _protocolBuffer.clear();
    _setStatus(Status.disconnected);
  }

  /// wait until client connected
  Future<void> waitUntilConnected() async {
    await waitUntil(Status.connected);
  }

  /// wait until status
  Future<void> waitUntil(Status s) async {
    if (status == s) {
      return;
    }
    await for (final st in statusStream) {
      if (st == s) {
        break;
      }
    }
  }

  /// Permanently dispose this client and release all resources.
  ///
  /// After calling [dispose], this client instance cannot be reused.
  /// Use [close] if you intend to reconnect later.
  Future<void> dispose() async {
    await close();
    await _statusController.close();
    await _errorController.close();
  }
}
