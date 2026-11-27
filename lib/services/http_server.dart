import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:flutter/services.dart';

typedef HttpStatusCallback = void Function(String message);

/// Legacy Dart server retained for the soak-test harness.
/// The Android app runs NativeHttpService so playback and UPnP use one server.
class HttpMediaServer {
  HttpMediaServer({
    required MethodChannel storage,
    required HttpStatusCallback onStatus,
  }) : _storage = storage,
       _onStatus = onStatus;

  static const int primaryPort = 8080;
  static const int alternatePort = 8081;
  static const List<int> _ports = [primaryPort, alternatePort];

  final MethodChannel _storage;
  final HttpStatusCallback _onStatus;
  HttpServer? _server;
  int? _port;
  String? _username;
  String? _password;

  bool get isRunning => _server != null;
  int? get activePort => _port;

  Future<void> start() async {
    if (isRunning) {
      _onStatus('HTTP server running on port $_port.');
      return;
    }

    final credentials = await _storage.invokeMapMethod<String, String>(
      'getHttpCredentials',
    );
    final username = credentials?['username'];
    final password = credentials?['password'];
    if (username == null ||
        username.isEmpty ||
        password == null ||
        password.isEmpty) {
      throw StateError('HTTP credentials are unavailable.');
    }

    Object? lastError;
    for (final port in _ports) {
      try {
        final server = await HttpServer.bind(
          InternetAddress.anyIPv4,
          port,
          shared: false,
        );
        _server = server;
        _port = port;
        _username = username;
        _password = password;
        server.listen(
          _handleRequest,
          onError: (Object error, StackTrace stackTrace) {
            _onStatus('HTTP listener error: $error');
          },
          onDone: () {
            if (!identical(_server, server)) return;
            _server = null;
            _port = null;
            _username = null;
            _password = null;
            _onStatus('HTTP listener closed unexpectedly.');
          },
        );
        _onStatus('HTTP server running on port $port.');
        return;
      } on SocketException catch (error) {
        lastError = error;
      }
    }
    throw StateError('Could not bind HTTP ports 8080 or 8081: $lastError');
  }

  Future<void> stop() async {
    final server = _server;
    if (server == null) {
      _onStatus('HTTP server stopped.');
      return;
    }
    _server = null;
    _port = null;
    _username = null;
    _password = null;
    await server.close(force: true);
    _onStatus('HTTP server stopped.');
  }

  Future<void> _handleRequest(HttpRequest request) async {
    final remote = request.connectionInfo?.remoteAddress;
    if (remote == null || !_isPrivateLanAddress(remote)) {
      request.response.statusCode = HttpStatus.forbidden;
      await request.response.close();
      return;
    }

    final path = request.uri.path;
    final method = request.method.toUpperCase();
    final publicMediaRead =
        (method == 'GET' || method == 'HEAD') &&
        (path == '/' ||
            path == '/files' ||
            path == '/files/' ||
            path.startsWith('/files/')) &&
        !path
            .split('/')
            .any((segment) => Uri.decodeComponent(segment) == '.receiver');
    if (!publicMediaRead &&
        !_isAuthorized(
          request.headers.value(HttpHeaders.authorizationHeader),
        )) {
      request.response.statusCode = HttpStatus.unauthorized;
      request.response.headers.set(
        HttpHeaders.wwwAuthenticateHeader,
        'Basic realm="HTTP Media Server"',
      );
      request.response.headers.contentType = ContentType.json;
      request.response.write('{"error":"Unauthorized"}');
      await request.response.close();
      return;
    }

    try {
      if (method == 'GET' || method == 'HEAD') {
        final headOnly = method == 'HEAD';
        if (path == '/api/status' || path == '/.receiver/status.json') {
          await _serveControlFile('.receiver/status.json', headOnly, request);
          return;
        }
        if (path.startsWith('/api/jobs/')) {
          final jobId = path.substring('/api/jobs/'.length);
          if (!_isValidJobId(jobId)) {
            await _sendError(request, HttpStatus.badRequest, 'Invalid job ID.');
            return;
          }
          await _serveControlFile(
            '.receiver/results/$jobId.json',
            headOnly,
            request,
          );
          return;
        }
        if (path.startsWith('/.receiver/results/') && path.endsWith('.json')) {
          final jobId = path.substring(
            '/.receiver/results/'.length,
            path.length - '.json'.length,
          );
          if (!_isValidJobId(jobId)) {
            await _sendError(request, HttpStatus.badRequest, 'Invalid job ID.');
            return;
          }
          await _serveControlFile(
            '.receiver/results/$jobId.json',
            headOnly,
            request,
          );
          return;
        }
        final storagePath = _extractFilesPath(path);
        if (storagePath == null) {
          await _sendError(request, HttpStatus.notFound, 'Unknown endpoint.');
          return;
        }
        await _serveStoragePath(storagePath, headOnly, request);
        return;
      }

      if (method == 'POST' && path == '/api/jobs') {
        await _createDownloadJob(request);
        return;
      }
      if (method == 'PUT' &&
          path.startsWith('/.receiver/jobs/') &&
          path.endsWith('.json')) {
        final jobId = path.substring(
          '/.receiver/jobs/'.length,
          path.length - '.json'.length,
        );
        if (!_isValidJobId(jobId)) {
          await _sendError(request, HttpStatus.badRequest, 'Invalid job ID.');
          return;
        }
        await _createDownloadJob(request, jobId: jobId);
        return;
      }
      if (method == 'POST' && (path == '/api/mkdir' || path == '/api/rename')) {
        final body = await _readJsonBody(request);
        if (path == '/api/mkdir') {
          final target = _normalizePath(body['path']?.toString() ?? '');
          if (target.isEmpty) {
            await _sendError(
              request,
              HttpStatus.badRequest,
              'Folder path is required.',
            );
            return;
          }
          await _storage.invokeMethod<void>('makeDirectory', {'path': target});
        } else {
          final source = _normalizePath(body['source']?.toString() ?? '');
          final destination = _normalizePath(
            body['destination']?.toString() ?? '',
          );
          if (source.isEmpty || destination.isEmpty) {
            await _sendError(
              request,
              HttpStatus.badRequest,
              'Source and destination paths are required.',
            );
            return;
          }
          await _storage.invokeMethod<void>('rename', {
            'source': source,
            'destination': destination,
          });
        }
        request.response.statusCode = HttpStatus.ok;
        request.response.headers.contentType = ContentType.json;
        request.response.write('{"ok":true}');
        await request.response.close();
        return;
      }

      if (method == 'PUT' || method == 'POST') {
        final storagePath = _extractFilesPath(path);
        if (storagePath == null || storagePath.isEmpty) {
          await _sendError(
            request,
            HttpStatus.badRequest,
            'Target file path is required.',
          );
          return;
        }
        await _handleUpload(storagePath, request);
        return;
      }

      if (method == 'DELETE') {
        final storagePath = _extractFilesPath(path);
        if (storagePath == null || storagePath.isEmpty) {
          await _sendError(
            request,
            HttpStatus.badRequest,
            'Target path is required.',
          );
          return;
        }
        final item = await _stat(storagePath);
        if (item['isDirectory'] == true) {
          await _storage.invokeMethod<void>('removeDirectory', {
            'path': storagePath,
          });
        } else {
          await _storage.invokeMethod<void>('delete', {'path': storagePath});
        }
        request.response.statusCode = HttpStatus.ok;
        request.response.headers.contentType = ContentType.json;
        request.response.write('{"ok":true}');
        await request.response.close();
        return;
      }

      await _sendError(
        request,
        HttpStatus.methodNotAllowed,
        'Unsupported HTTP method.',
      );
    } on PlatformException catch (error) {
      await _sendError(
        request,
        HttpStatus.notFound,
        error.message ?? error.code,
      );
    } on StateError catch (error) {
      await _sendError(request, HttpStatus.notFound, error.message);
    } on FormatException {
      await _sendError(request, HttpStatus.badRequest, 'Invalid request.');
    }
  }

  Future<void> _createDownloadJob(HttpRequest request, {String? jobId}) async {
    final json = await _readJsonBody(request);
    final requestedId = json['id']?.toString().trim();
    final id =
        jobId ??
        (requestedId == null || requestedId.isEmpty
            ? 'job_${DateTime.now().microsecondsSinceEpoch}'
            : requestedId);
    final url = json['url']?.toString().trim() ?? '';
    final uri = Uri.tryParse(url);
    if (!_isValidJobId(id) ||
        uri == null ||
        (uri.scheme != 'http' && uri.scheme != 'https') ||
        uri.host.isEmpty) {
      await _sendError(
        request,
        HttpStatus.badRequest,
        'A valid job ID and HTTP(S) URL are required.',
      );
      return;
    }
    json['id'] = id;
    final bytes = utf8.encode(jsonEncode(json));
    if (bytes.length > 32 * 1024) {
      await _sendError(
        request,
        HttpStatus.requestEntityTooLarge,
        'Download job exceeds 32 KB.',
      );
      return;
    }
    final writerId = await _storage.invokeMethod<int>('startWriting', {
      'path': '.receiver/jobs/$id.json',
      'append': false,
      'offset': 0,
    });
    if (writerId == null) {
      throw StateError('Could not create the download job.');
    }
    var finished = false;
    try {
      await _storage.invokeMethod<void>('writeChunk', {
        'writerId': writerId,
        'bytes': Uint8List.fromList(bytes),
      });
      await _storage.invokeMethod<void>('finishWriting', {
        'writerId': writerId,
      });
      finished = true;
      request.response.statusCode = HttpStatus.created;
      request.response.headers.contentType = ContentType.json;
      request.response.write(jsonEncode({'ok': true, 'id': id}));
      await request.response.close();
    } finally {
      if (!finished) {
        await _storage.invokeMethod<void>('cancelWriting', {
          'writerId': writerId,
        });
      }
    }
  }

  Future<Map<String, dynamic>> _readJsonBody(HttpRequest request) async {
    final builder = BytesBuilder(copy: false);
    await for (final chunk in request) {
      if (builder.length + chunk.length > 64 * 1024) {
        throw const FormatException('Request body is too large.');
      }
      builder.add(chunk);
    }
    final decoded = jsonDecode(utf8.decode(builder.takeBytes()));
    if (decoded is! Map<String, dynamic>) {
      throw const FormatException('Expected a JSON object.');
    }
    return decoded;
  }

  Future<void> _serveControlFile(
    String storagePath,
    bool headOnly,
    HttpRequest request,
  ) async {
    final readerId = await _storage.invokeMethod<int>('startReading', {
      'path': storagePath,
      'offset': 0,
    });
    if (readerId == null) {
      await _sendError(request, HttpStatus.notFound, 'Resource not found.');
      return;
    }
    final builder = BytesBuilder(copy: false);
    try {
      while (true) {
        final chunk = await _storage.invokeMethod<Uint8List>('readChunk', {
          'readerId': readerId,
          'maxBytes': 32 * 1024,
        });
        if (chunk == null || chunk.isEmpty) break;
        builder.add(chunk);
      }
    } finally {
      await _storage.invokeMethod<void>('closeReading', {'readerId': readerId});
    }
    final bytes = builder.takeBytes();
    request.response.statusCode = HttpStatus.ok;
    request.response.headers.contentType = ContentType.json;
    request.response.headers.contentLength = bytes.length;
    if (!headOnly) {
      request.response.add(bytes);
    }
    await request.response.close();
  }

  Future<void> _serveStoragePath(
    String storagePath,
    bool headOnly,
    HttpRequest request,
  ) async {
    final item = await _stat(storagePath);
    if (item['isDirectory'] == true) {
      final items = await _listDirectory(storagePath);
      final encoded = jsonEncode({'path': storagePath, 'items': items});
      final bytes = utf8.encode(encoded);
      request.response.statusCode = HttpStatus.ok;
      request.response.headers.contentType = ContentType.json;
      request.response.headers.contentLength = bytes.length;
      if (!headOnly) {
        request.response.add(bytes);
      }
      await request.response.close();
      return;
    }

    final fileSize = _asInt(item['size']);
    final rangeHeader = request.headers.value(HttpHeaders.rangeHeader);
    var start = 0;
    var end = fileSize > 0 ? fileSize - 1 : 0;
    var partial = false;

    if (rangeHeader != null && rangeHeader.toLowerCase().startsWith('bytes=')) {
      if (fileSize <= 0) {
        request.response.statusCode = HttpStatus.requestedRangeNotSatisfiable;
        request.response.headers.set(
          HttpHeaders.contentRangeHeader,
          'bytes */$fileSize',
        );
        await request.response.close();
        return;
      }
      final spec = rangeHeader
          .substring('bytes='.length)
          .split(',')
          .first
          .trim();
      final dash = spec.indexOf('-');
      if (dash < 0) {
        request.response.statusCode = HttpStatus.requestedRangeNotSatisfiable;
        await request.response.close();
        return;
      }
      final startStr = spec.substring(0, dash).trim();
      final endStr = spec.substring(dash + 1).trim();
      if (startStr.isEmpty) {
        final suffix = int.parse(endStr);
        start = (fileSize - suffix).clamp(0, fileSize);
        end = fileSize - 1;
      } else {
        start = int.parse(startStr);
        end = endStr.isEmpty ? fileSize - 1 : int.parse(endStr);
      }
      if (start < 0 || start >= fileSize || end < start) {
        request.response.statusCode = HttpStatus.requestedRangeNotSatisfiable;
        request.response.headers.set(
          HttpHeaders.contentRangeHeader,
          'bytes */$fileSize',
        );
        await request.response.close();
        return;
      }
      if (end >= fileSize) end = fileSize - 1;
      partial = true;
    }

    final contentLength = fileSize == 0 ? 0 : (end - start + 1);
    request.response.statusCode = partial
        ? HttpStatus.partialContent
        : HttpStatus.ok;
    request.response.headers.set(HttpHeaders.acceptRangesHeader, 'bytes');
    if (partial) {
      request.response.headers.set(
        HttpHeaders.contentRangeHeader,
        'bytes $start-$end/$fileSize',
      );
    }
    request.response.headers.contentLength = contentLength;
    if (headOnly || contentLength == 0) {
      await request.response.close();
      return;
    }

    final readerId = await _storage.invokeMethod<int>('startReading', {
      'path': storagePath,
      'offset': start,
    });
    if (readerId == null) {
      throw StateError('Could not open the HTTP file.');
    }
    try {
      var remaining = contentLength;
      while (remaining > 0) {
        final chunk = await _storage.invokeMethod<Uint8List>('readChunk', {
          'readerId': readerId,
          'maxBytes': remaining < 64 * 1024 ? remaining : 64 * 1024,
        });
        if (chunk == null || chunk.isEmpty) break;
        final slice = chunk.length > remaining
            ? Uint8List.sublistView(chunk, 0, remaining)
            : chunk;
        request.response.add(slice);
        remaining -= slice.length;
      }
      await request.response.close();
    } finally {
      await _storage.invokeMethod<void>('closeReading', {'readerId': readerId});
    }
  }

  Future<void> _handleUpload(String storagePath, HttpRequest request) async {
    final append =
        request.headers.value('x-append')?.toLowerCase() == 'true' ||
        request.uri.queryParameters['append'] == 'true';
    final writerId = await _storage.invokeMethod<int>('startWriting', {
      'path': storagePath,
      'append': append,
      'offset': 0,
    });
    if (writerId == null) {
      throw StateError('Could not create the HTTP file.');
    }
    var finished = false;
    try {
      await for (final chunk in request) {
        await _storage.invokeMethod<void>('writeChunk', {
          'writerId': writerId,
          'bytes': chunk,
        });
      }
      await _storage.invokeMethod<void>('finishWriting', {
        'writerId': writerId,
      });
      finished = true;
      request.response.statusCode = HttpStatus.created;
      request.response.headers.contentType = ContentType.json;
      request.response.write('{"ok":true}');
      await request.response.close();
    } finally {
      if (!finished) {
        await _storage.invokeMethod<void>('cancelWriting', {
          'writerId': writerId,
        });
      }
    }
  }

  Future<Map<dynamic, dynamic>> _stat(String path) async {
    final result = await _storage.invokeMapMethod<dynamic, dynamic>('stat', {
      'path': path,
    });
    if (result == null) throw StateError('HTTP item does not exist.');
    return result;
  }

  Future<List<Map<dynamic, dynamic>>> _listDirectory(String path) async {
    final result = await _storage.invokeListMethod<dynamic>('listDirectory', {
      'path': path,
    });
    if (result == null) throw StateError('Could not list the HTTP folder.');
    return result.whereType<Map<dynamic, dynamic>>().toList();
  }

  String? _extractFilesPath(String rawPath) {
    if (rawPath == '/' || rawPath == '/files' || rawPath == '/files/') {
      return '';
    }
    if (rawPath.startsWith('/files/')) {
      return _normalizePath(Uri.decodeComponent(rawPath.substring(7)));
    }
    return null;
  }

  String _normalizePath(String argument) {
    if (argument.codeUnits.any((unit) => unit < 0x20 || unit == 0x7f) ||
        argument.contains('\\')) {
      throw const FormatException('Invalid HTTP path');
    }
    final parts = <String>[];
    for (final part in argument.split('/')) {
      if (part.isEmpty || part == '.') continue;
      if (part == '..') {
        if (parts.isNotEmpty) parts.removeLast();
      } else {
        parts.add(part);
      }
    }
    return parts.join('/');
  }

  bool _isValidJobId(String value) =>
      RegExp(r'^[A-Za-z0-9_-]{1,64}$').hasMatch(value);

  bool _isAuthorized(String? header) {
    if (header == null || !header.toLowerCase().startsWith('basic ')) {
      return false;
    }
    try {
      final decoded = utf8.decode(base64Decode(header.substring(6).trim()));
      final colon = decoded.indexOf(':');
      if (colon < 0) return false;
      final reqUser = decoded.substring(0, colon);
      final reqPass = decoded.substring(colon + 1);
      return _constantTimeEquals(reqUser, _username ?? '') &&
          _constantTimeEquals(reqPass, _password ?? '');
    } on FormatException {
      return false;
    }
  }

  Future<void> _sendError(
    HttpRequest request,
    int statusCode,
    String message,
  ) async {
    request.response.statusCode = statusCode;
    request.response.headers.contentType = ContentType.json;
    request.response.write(jsonEncode({'error': message}));
    await request.response.close();
  }
}

bool _isPrivateLanAddress(InternetAddress address) {
  if (address.type != InternetAddressType.IPv4) return false;
  final bytes = address.rawAddress;
  return bytes[0] == 10 ||
      (bytes[0] == 192 && bytes[1] == 168) ||
      (bytes[0] == 172 && bytes[1] >= 16 && bytes[1] <= 31);
}

bool _constantTimeEquals(String first, String second) {
  final a = utf8.encode(first);
  final b = utf8.encode(second);
  var difference = a.length ^ b.length;
  final length = a.length > b.length ? a.length : b.length;
  for (var i = 0; i < length; i++) {
    difference |= (i < a.length ? a[i] : 0) ^ (i < b.length ? b[i] : 0);
  }
  return difference == 0;
}

int _asInt(Object? value) => value is num ? value.toInt() : 0;
