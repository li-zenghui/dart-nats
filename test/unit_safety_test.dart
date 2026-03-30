import 'package:dart_nats/dart_nats.dart';
import 'package:test/test.dart';

String _mutateBase32Char(String input) {
  if (input.isEmpty) {
    return input;
  }
  final index = input.length ~/ 2;
  final current = input[index];
  final replacement = current == 'A' ? 'B' : 'A';
  return input.substring(0, index) + replacement + input.substring(index + 1);
}

void main() {
  group('client guard rails', () {
    test('registerJsonDecoder<dynamic> throws', () {
      final client = Client();
      expect(
        () => client.registerJsonDecoder<dynamic>((s) => s),
        throwsA(isA<NatsException>()),
      );
    });
  });

  group('nkeys checksum validation', () {
    test('fromSeed rejects invalid checksum', () {
      const seed = 'SUAKJESHKJ5POJJINJFMCVYAASA7LQTL5ZOMMTYOWRZCM3JRZRS3OIVKZA';
      final broken = _mutateBase32Char(seed);
      expect(() => Nkeys.fromSeed(broken), throwsA(isA<NkeysException>()));
    });

    test('decode rejects invalid checksum', () {
      const pub = 'UDXU4RCSJNZOIQHZNWXHXORDPRTGNJAHAHFRGZNEEJCPQTT2M7NLCNF4';
      final broken = _mutateBase32Char(pub);
      expect(
        () => Nkeys.decode(PrefixByteUser, broken),
        throwsA(isA<NkeysException>()),
      );
    });
  });
}
