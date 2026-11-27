import 'dart:convert';

import 'package:flutter/foundation.dart';
import 'package:flutter/services.dart';

import '../app_config.dart';

class DiagnosticsLogService {
  static Future<bool> record(
    String event, {
    Map<String, Object?> details = const {},
  }) async {
    final entry = jsonEncode({
      'timestamp': DateTime.now().toUtc().toIso8601String(),
      'event': event,
      ...details,
    });
    try {
      await downloadStorageChannel.invokeMethod<void>('appendDiagnosticLog', {
        'entry': entry,
      });
      return true;
    } on PlatformException catch (error) {
      debugPrint(
        'Could not persist diagnostic event "$event": ${error.message}',
      );
      return false;
    } on MissingPluginException catch (error) {
      debugPrint('Could not persist diagnostic event "$event": $error');
      return false;
    }
  }

  static Future<String> readLogs() async {
    return await downloadStorageChannel.invokeMethod<String>(
          'getDiagnosticLogs',
        ) ??
        '';
  }

  static Future<void> clearLogs() async {
    await downloadStorageChannel.invokeMethod<void>('clearDiagnosticLogs');
  }

  static Future<Map<String, Object?>> readSystemInfo() async {
    try {
      final info = await downloadStorageChannel
          .invokeMapMethod<dynamic, dynamic>('getDiagnosticSystemInfo');
      return info == null ? {} : Map<String, Object?>.from(info);
    } on PlatformException catch (error) {
      debugPrint('Could not read diagnostic system info: ${error.message}');
      return {};
    } on MissingPluginException catch (error) {
      debugPrint('Could not read diagnostic system info: $error');
      return {};
    }
  }
}
