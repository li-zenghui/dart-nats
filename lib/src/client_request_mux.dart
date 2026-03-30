part of 'client.dart';

class _PendingRequest {
  final Completer<Message> completer;
  final Timer timer;

  _PendingRequest(this.completer, this.timer);
}

class _RequestTicket {
  final String token;
  final String inbox;
  final Future<Message> response;
  final void Function() _cancel;
  bool _cancelled = false;

  _RequestTicket(this.token, this.inbox, this.response, this._cancel);

  void cancel() {
    if (_cancelled) {
      return;
    }
    _cancelled = true;
    _cancel();
  }
}

class _RequestMux {
  final String Function() _nextToken;

  _RequestMux(this._nextToken);

  String? _baseInbox;
  Subscription<dynamic>? _sub;
  StreamSubscription? _subStream;

  final _pendingRequests = <String, _PendingRequest>{};

  Subscription<dynamic>? get subscription => _sub;

  Future<void> ensureInitialized({
    required String inboxPrefix,
    required Subscription<dynamic> Function(String subject) subscribe,
  }) async {
    if (_baseInbox != null && _sub != null) {
      return;
    }

    _baseInbox =
        inboxPrefix == '_INBOX' ? '$inboxPrefix.${_nextToken()}' : inboxPrefix;

    _sub = subscribe('${_baseInbox!}.>');
    await _subStream?.cancel();
    _subStream = _sub!.stream.listen(_onMuxMessage);
  }

  _RequestTicket createTicket(Duration timeout) {
    if (_baseInbox == null) {
      throw NatsException('request mux is not initialized');
    }

    final token = _nextToken();
    final inbox = '${_baseInbox!}.$token';

    final completer = Completer<Message>();
    final timer = Timer(timeout, () {
      final pending = _pendingRequests.remove(token);
      if (pending != null && !pending.completer.isCompleted) {
        pending.completer.completeError(
          TimeoutException('request time > $timeout'),
        );
      }
    });

    _pendingRequests[token] = _PendingRequest(completer, timer);

    return _RequestTicket(
      token,
      inbox,
      completer.future,
      () {
        final pending = _pendingRequests.remove(token);
        if (pending != null) {
          pending.timer.cancel();
        }
      },
    );
  }

  void failAll(Object error) {
    final pending = Map<String, _PendingRequest>.from(_pendingRequests);
    _pendingRequests.clear();

    for (final entry in pending.values) {
      entry.timer.cancel();
      if (!entry.completer.isCompleted) {
        entry.completer.completeError(error);
      }
    }
  }

  Future<void> dispose() async {
    failAll(NatsException('request mux disposed'));

    await _subStream?.cancel();
    _subStream = null;

    await _sub?.close();
    _sub = null;

    _baseInbox = null;
  }

  void _onMuxMessage(Message msg) {
    final subject = msg.subject;
    if (subject == null || _baseInbox == null) {
      return;
    }

    final prefix = '${_baseInbox!}.';
    if (!subject.startsWith(prefix)) {
      return;
    }

    final token = subject.substring(prefix.length);
    final pending = _pendingRequests.remove(token);
    if (pending == null) {
      return;
    }

    pending.timer.cancel();
    if (!pending.completer.isCompleted) {
      pending.completer.complete(msg);
    }
  }
}
