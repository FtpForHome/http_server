import 'dart:convert';
import 'dart:io';

import 'package:flutter/services.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:http_server/services/http_server.dart';

const _storage = MethodChannel('com.example.http_server/download_storage');
const _username = 'soak-user';
const _password = 'soak-password';
const _heartbeatInterval = Duration(seconds: 30);

final _soakDuration = _parseDuration(Platform.environment['HTTP_SOAK_DURATION']);

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();

  late HttpMediaServer server;

  setUp(() async {
    TestDefaultBinaryMessengerBinding.instance.defaultBinaryMessenger
        .setMockMethodCallHandler(_storage, (call) async {
          if (call.method == 'getHttpCredentials') {
            return {'username': _username, 'password': _password};
          }
          if (call.method == 'stat') {
            return {'name': 'sample.mp4', 'isDirectory': false, 'size': 10};
          }
          if (call.method == 'startReading') return 1;
          if (call.method == 'readChunk') {
            return Uint8List.fromList(utf8.encode('0123456789'));
          }
          if (call.method == 'closeReading') return null;
          throw MissingPluginException('Unexpected method: ${call.method}');
        });
    server = HttpMediaServer(storage: _storage, onStatus: (_) {});
    await server.start();
  });

  tearDown(() async {
    await server.stop();
    TestDefaultBinaryMessengerBinding.instance.defaultBinaryMessenger
        .setMockMethodCallHandler(_storage, null);
  });

  test('HTTP server starts and stops cleanly', () async {
    expect(server.isRunning, isTrue);
    expect(server.activePort, isNotNull);
  });

  test(
    'HTTP listener stays available for the configured soak duration',
    () async {
      final duration = _soakDuration!;
      final address = await _privateLanAddress();
      if (address == null) {
        markTestSkipped('No private IPv4 network interface is available.');
      }

      final client = HttpClient();
      final auth =
          'Basic ${base64Encode(utf8.encode('$_username:$_password'))}';
      final deadline = DateTime.now().add(duration);

      try {
        while (DateTime.now().isBefore(deadline)) {
          final remaining = deadline.difference(DateTime.now());
          await Future<void>.delayed(
            remaining < _heartbeatInterval ? remaining : _heartbeatInterval,
          );
          if (!DateTime.now().isBefore(deadline)) break;

          final request = await client.getUrl(
            Uri.parse('http://${address!.address}:${server.activePort}/files/sample.mp4'),
          );
          request.headers.set(HttpHeaders.authorizationHeader, auth);
          request.headers.set(HttpHeaders.rangeHeader, 'bytes=0-3');
          final response = await request.close();
          expect(response.statusCode, HttpStatus.partialContent);
          await response.drain<void>();
        }
      } finally {
        client.close(force: true);
      }
    },
    skip: _soakDuration == null
        ? 'Set HTTP_SOAK_DURATION (for example 1h or 1d) to run this soak test.'
        : false,
    timeout: _soakDuration == null
        ? const Timeout(Duration(seconds: 30))
        : Timeout(_soakDuration! + const Duration(minutes: 1)),
  );
}

Duration? _parseDuration(String? value) {
  if (value == null) return null;
  final match = RegExp(r'^(\d+)(s|m|h|d)$').firstMatch(value);
  if (match == null) {
    throw FormatException(
      'HTTP_SOAK_DURATION must be a positive number followed by s, m, h, or d.',
      value,
    );
  }
  final amount = int.parse(match.group(1)!);
  if (amount < 1) {
    throw FormatException('HTTP_SOAK_DURATION must be positive.', value);
  }
  switch (match.group(2)) {
    case 's':
      return Duration(seconds: amount);
    case 'm':
      return Duration(minutes: amount);
    case 'h':
      return Duration(hours: amount);
    case 'd':
      return Duration(days: amount);
  }
  throw FormatException('Unsupported HTTP_SOAK_DURATION unit.', value);
}

Future<InternetAddress?> _privateLanAddress() async {
  final interfaces = await NetworkInterface.list(
    type: InternetAddressType.IPv4,
    includeLoopback: false,
  );
  for (final interface in interfaces) {
    for (final address in interface.addresses) {
      final bytes = address.rawAddress;
      if (bytes[0] == 10 ||
          (bytes[0] == 172 && bytes[1] >= 16 && bytes[1] <= 31) ||
          (bytes[0] == 192 && bytes[1] == 168)) {
        return address;
      }
    }
  }
  return null;
}
