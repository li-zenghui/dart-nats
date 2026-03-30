# Dart-NATS
A lightweight NATS client for Dart/Flutter.

This repository has been refactored for better runtime safety, clearer state handling,
and more predictable reconnect/request behavior.

## Highlights
- TCP (`nats://`) + TLS (`tls://`) + WebSocket (`ws://`, `wss://`)
- Publish / Subscribe / Queue Subscribe
- Request / Reply with concurrent request multiplexing
- Reconnect and subscription replay
- Offline publish buffering with configurable cap
- NKEY/JWT/User-Pass/Token authentication
- Header support (`HPUB` / `HMSG`)

## Quick Start
```dart
import 'package:dart_nats/dart_nats.dart';

Future<void> main() async {
  final client = Client();
  await client.connect(Uri.parse('nats://localhost:4222'));

  final sub = client.sub('demo.hello');
  await client.pubString('demo.hello', 'hello');

  final msg = await sub.stream.first;
  print(msg.string);

  await client.close();
}
```

## Connection Lifecycle
```dart
final client = Client();

// Infinite background reconnect
unawaited(client.connect(
  Uri.parse('nats://localhost:4222'),
  retry: true,
  retryCount: -1,
  retryInterval: 2,
));

await client.waitUntilConnected();

client.statusStream.listen((s) {
  print('status: $s');
});

client.errorStream.listen((e) {
  print('nats error: $e');
});
```

## Publish Buffering
When disconnected, publish can be buffered.

```dart
final client = Client();
client.defaultPubBuffer = true;
client.maxBufferedPublishes = 2048;

await client.pubString('foo.bar', 'queued while disconnected');
```

## Request / Reply
`request()` now supports concurrent in-flight requests safely.

```dart
final client = Client();
await client.connect(Uri.parse('nats://localhost:4222'));

final m1 = client.requestString('svc.a', 'payload-a');
final m2 = client.requestString('svc.b', 'payload-b');

final r1 = await m1;
final r2 = await m2;
print(r1.string);
print(r2.string);
```

## Structured Data
```dart
class Student {
  final String id;
  Student(this.id);
  factory Student.fromJson(Map<String, dynamic> json) => Student(json['id']);
}

Student decodeStudent(String s) {
  final map = jsonDecode(s) as Map<String, dynamic>;
  return Student.fromJson(map);
}

final client = Client();
client.registerJsonDecoder<Student>(decodeStudent);

await client.connect(Uri.parse('nats://localhost:4222'));
final sub = client.sub<Student>('student.created');
```

## Authentication
```dart
// Token
await client.connect(
  Uri.parse('nats://localhost:4222'),
  connectOption: ConnectOption(authToken: 'mytoken'),
);

// User/Pass
await client.connect(
  Uri.parse('nats://localhost:4222'),
  connectOption: ConnectOption(user: 'foo', pass: 'bar'),
);

// NKEY/JWT
client.seed = 'SUAXXXXX...';
await client.connect(
  Uri.parse('nats://localhost:4222'),
  connectOption: ConnectOption(
    nkey: 'UDXXXXX...',
    jwt: 'eyJ....',
  ),
);
```

## Notes
- If you require strict server ACK behavior for each command, set `ConnectOption(verbose: true)`.
- When using `retry: true` with `retryCount: -1`, `connect()` can wait forever; run it with `unawaited(...)` for background retry.
- `registerJsonDecoder<dynamic>` is intentionally rejected.
- `Nkeys` decoding validates checksum.

## Local Integration Tests
Tests under `test/` expect local NATS servers from `docker-compose.yml`.

```bash
docker-compose up
```
