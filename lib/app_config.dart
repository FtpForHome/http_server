import 'package:flutter/services.dart';

const String kDeviceName = 'Old Phone Media Node';

const MethodChannel deviceChannel = MethodChannel(
  'com.example.http_server/device',
);
const MethodChannel downloadStorageChannel = MethodChannel(
  'com.example.http_server/download_storage',
);
