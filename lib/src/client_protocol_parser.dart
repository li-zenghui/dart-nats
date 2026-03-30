part of 'client.dart';

enum _ReceiveState {
  idle,
  msg,
}

class _ParsedOp {
  final String rawLine;
  final String op;
  final String data;

  _ParsedOp(this.rawLine, this.op, this.data);
}

class _ScanResult {
  final int lineEndIndex;
  final _ParsedOp parsed;

  _ScanResult(this.lineEndIndex, this.parsed);
}

class _ProtocolBuffer {
  List<int> _buffer = [];
  _ReceiveState _receiveState = _ReceiveState.idle;
  _ScanResult? _cachedScan;

  void _invalidateCache() {
    _cachedScan = null;
  }

  void addChunk(List<int> chunk) {
    _buffer.addAll(chunk);
    _invalidateCache();
  }

  void clear() {
    _buffer = [];
    _receiveState = _ReceiveState.idle;
    _invalidateCache();
  }

  _ScanResult? _scanNextOp() {
    if (_receiveState != _ReceiveState.idle) {
      return null;
    }

    if (_cachedScan != null) {
      return _cachedScan;
    }

    final n13 = _buffer.indexOf(13);
    if (n13 < 0) {
      return null;
    }

    final line = String.fromCharCodes(_buffer.take(n13));
    final lineTrim = line.trim();

    final i = line.indexOf(' ');
    late final String op;
    late final String data;
    if (i != -1) {
      op = line.substring(0, i).trim().toLowerCase();
      data = line.substring(i).trim();
    } else {
      op = line.trim().toLowerCase();
      data = '';
    }

    if (op == 'msg' || op == 'hmsg') {
      final parts = lineTrim.split(RegExp(r'\s+'));
      final len = int.tryParse(parts.last) ?? -1;
      if (len < 0) {
        return null;
      }
      final required = n13 + 2 + len + 2;
      if (_buffer.length < required) {
        return null;
      }
    }

    _cachedScan = _ScanResult(n13, _ParsedOp(line, op, data));
    return _cachedScan;
  }

  bool canProcessNextOp() {
    return _scanNextOp() != null;
  }

  _ParsedOp? popNextOp() {
    final scan = _scanNextOp();
    if (scan == null) {
      return null;
    }

    final nextLineIndex = scan.lineEndIndex;
    if (_buffer.length > nextLineIndex + 2) {
      _buffer.removeRange(0, nextLineIndex + 2);
    } else {
      _buffer = [];
    }

    final op = scan.parsed.op;

    if (op == 'msg' || op == 'hmsg') {
      _receiveState = _ReceiveState.msg;
    }

    _invalidateCache();
    return scan.parsed;
  }

  Uint8List? popPayload(int length) {
    if (_buffer.length < length) {
      return null;
    }

    final payload = Uint8List.fromList(_buffer.sublist(0, length));

    if (_buffer.length > length + 2) {
      _buffer.removeRange(0, length + 2);
    } else {
      _buffer = [];
    }

    _receiveState = _ReceiveState.idle;
    _invalidateCache();
    return payload;
  }
}
