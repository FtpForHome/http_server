import 'dart:async';
import 'dart:io';

import 'package:flutter/services.dart';
import 'package:material_ui/material_ui.dart';

import '../app_config.dart';
import '../utils/network_utils.dart';
import 'diagnostics_log_page.dart';

const int _httpPrimaryPort = 8080;
const int _httpAlternatePort = 8081;

class _ReceiverLogo extends StatelessWidget {
  const _ReceiverLogo();

  @override
  Widget build(BuildContext context) {
    return Semantics(
      label: 'Media receiver logo',
      image: true,
      child: SizedBox(
        width: 96,
        height: 96,
        child: Stack(
          children: [
            Container(
              width: 88,
              height: 88,
              decoration: const BoxDecoration(
                shape: BoxShape.circle,
                gradient: LinearGradient(
                  begin: Alignment.topLeft,
                  end: Alignment.bottomRight,
                  colors: [Color(0xFF0F766E), Color(0xFF2DD4BF)],
                ),
                boxShadow: [
                  BoxShadow(
                    color: Color(0x3314B8A6),
                    blurRadius: 20,
                    offset: Offset(0, 8),
                  ),
                ],
              ),
              child: const Icon(
                Icons.wifi_tethering_rounded,
                color: Colors.white,
                size: 50,
              ),
            ),
            Positioned(
              right: 0,
              bottom: 0,
              child: Container(
                width: 36,
                height: 36,
                decoration: BoxDecoration(
                  color: const Color(0xFFF0FDFA),
                  shape: BoxShape.circle,
                  border: Border.all(color: Colors.white, width: 3),
                  boxShadow: const [
                    BoxShadow(
                      color: Color(0x260F766E),
                      blurRadius: 8,
                      offset: Offset(0, 3),
                    ),
                  ],
                ),
                child: const Icon(
                  Icons.play_arrow_rounded,
                  color: Color(0xFF0F766E),
                  size: 25,
                ),
              ),
            ),
          ],
        ),
      ),
    );
  }
}

class ReceiverHomePage extends StatefulWidget {
  const ReceiverHomePage({super.key});
  @override
  State<ReceiverHomePage> createState() => _ReceiverHomePageState();
}

class _ReceiverHomePageState extends State<ReceiverHomePage>
    with WidgetsBindingObserver {
  String? _downloadDirectory;
  String _httpStatusText = 'Loading HTTP status...';
  String? _httpUsername;
  String? _httpPassword;
  String? _httpAddress;
  int? _httpPort;
  bool _httpRunning = false;
  bool _httpBusy = false;
  bool _isChoosingDirectory = false;
  Timer? _httpStatusTimer;

  @override
  void initState() {
    super.initState();
    WidgetsBinding.instance.addObserver(this);
    _syncDeviceContext();
    _loadServerSettings();
    _httpStatusTimer = Timer.periodic(
      const Duration(seconds: 15),
      (_) => _refreshHttpStatus(),
    );
  }

  @override
  void dispose() {
    WidgetsBinding.instance.removeObserver(this);
    _httpStatusTimer?.cancel();
    super.dispose();
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState state) {
    if (state == AppLifecycleState.resumed) {
      _syncDeviceContext();
      _loadServerSettings();
    }
  }

  Future<void> _syncDeviceContext() async {
    try {
      final downloadDirectory = await deviceChannel.invokeMethod<String>(
        'getDownloadDirectory',
      );
      if (downloadDirectory != null && downloadDirectory.isNotEmpty) {
        if (mounted) {
          setState(() => _downloadDirectory = downloadDirectory);
        }
      }
    } on PlatformException catch (error) {
      if (mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          SnackBar(
            content: Text(
              'Could not load the download folder: '
              '${error.message ?? error.code}',
            ),
          ),
        );
      }
    }
  }

  Future<void> _loadServerSettings() async {
    try {
      final credentials = await downloadStorageChannel
          .invokeMapMethod<String, String>('getHttpCredentials');
      final httpEnabled = await downloadStorageChannel.invokeMethod<bool>(
        'isHttpEnabled',
      );
      final httpStatus = await downloadStorageChannel
          .invokeMapMethod<dynamic, dynamic>('getNativeHttpStatus');
      final address = await _getLocalLanAddress();
      if (!mounted) return;
      final httpMessage = httpStatus == null
          ? null
          : httpStatus['message']?.toString();
      setState(() {
        _httpUsername = credentials?['username'];
        _httpPassword = credentials?['password'];
        _httpAddress = address;
        _httpRunning = httpStatus?['running'] == true;
        final httpPort = httpStatus?['port'];
        _httpPort = _httpRunning && httpPort is num ? httpPort.toInt() : null;
        _httpStatusText = _httpRunning
            ? httpMessage ?? 'HTTP server is running.'
            : httpEnabled == true
            ? 'HTTP is enabled but is not currently running.'
            : 'HTTP server is stopped.';
        _httpBusy = false;
      });
    } on PlatformException catch (error) {
      if (mounted) {
        setState(() {
          _httpStatusText = 'HTTP unavailable: ${error.message}';
          _httpBusy = false;
        });
      }
    }
  }

  Future<String?> _getLocalLanAddress() async {
    try {
      final interfaces = await NetworkInterface.list(
        type: InternetAddressType.IPv4,
        includeLoopback: false,
      );
      for (final interface in interfaces) {
        for (final address in interface.addresses) {
          if (isPrivateLanIp(address)) return address.address;
        }
      }
    } on SocketException {
      return null;
    }
    return null;
  }

  Future<void> _refreshHttpStatus() async {
    try {
      final status = await downloadStorageChannel
          .invokeMapMethod<dynamic, dynamic>('getNativeHttpStatus');
      if (!mounted || status == null) return;
      final running = status['running'] == true;
      final port = status['port'];
      final message =
          status['message']?.toString() ?? 'HTTP status unavailable.';
      setState(() {
        _httpRunning = running;
        _httpPort = running && port is num && port.toInt() > 0
            ? port.toInt()
            : null;
        _httpStatusText = message;
      });
    } on PlatformException catch (error) {
      if (mounted) {
        setState(() {
          _httpRunning = false;
          _httpBusy = false;
          _httpPort = null;
          _httpStatusText = 'HTTP unavailable: ${error.message ?? error.code}';
        });
      }
    }
  }

  Future<void> _startHttpServer() async {
    setState(() {
      _httpBusy = true;
      _httpStatusText = 'Starting HTTP server...';
    });
    try {
      final localNetworkGranted = await deviceChannel
          .invokeMethod<bool>('requestLocalNetworkPermission');
      if (localNetworkGranted == false) {
        throw StateError('Allow local network access so VLC on your TV can find and stream media.');
      }
      await downloadStorageChannel.invokeMethod<void>('startNativeHttpService');
      String lastMessage = 'Native HTTP server did not start.';
      for (var attempt = 0; attempt < 40; attempt++) {
        final status = await downloadStorageChannel
            .invokeMapMethod<dynamic, dynamic>('getNativeHttpStatus');
        if (status?['running'] == true && status?['port'] is num) {
          await _refreshHttpStatus();
          return;
        }
        lastMessage = status?['message']?.toString() ?? lastMessage;
        await Future<void>.delayed(const Duration(milliseconds: 250));
      }
      throw StateError(lastMessage);
    } on PlatformException catch (error) {
      if (!mounted) return;
      setState(() {
        _httpBusy = false;
        _httpStatusText =
            'Could not start HTTP server: ${error.message ?? error.code}';
      });
    } on StateError catch (error) {
      if (!mounted) return;
      setState(() {
        _httpBusy = false;
        _httpStatusText = error.message;
      });
    } finally {
      if (mounted) {
        await _refreshHttpStatus();
        if (mounted) setState(() => _httpBusy = false);
      }
    }
  }

  Future<void> _stopHttpServer() async {
    setState(() {
      _httpBusy = true;
      _httpStatusText = 'Stopping HTTP server...';
    });
    try {
      await downloadStorageChannel.invokeMethod<void>('stopNativeHttpService');
      await _refreshHttpStatus();
      if (mounted) setState(() => _httpBusy = false);
    } on PlatformException catch (error) {
      if (!mounted) return;
      setState(() {
        _httpBusy = false;
        _httpStatusText =
            'Could not stop HTTP server: ${error.message ?? error.code}';
      });
    }
  }

  Future<void> _selectDownloadDirectory() async {
    setState(() => _isChoosingDirectory = true);
    try {
      final path = await deviceChannel.invokeMethod<String>(
        'pickDownloadDirectory',
      );
      if (path != null && path.isNotEmpty) {
        if (mounted) {
          setState(() => _downloadDirectory = path);
        }
      }
    } on PlatformException catch (error) {
      if (mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          SnackBar(
            content: Text(
              error.message ?? 'Could not use the selected folder.',
            ),
          ),
        );
      }
    } finally {
      if (mounted) {
        setState(() => _isChoosingDirectory = false);
      }
    }
  }

  String _displayDownloadDirectory(String path) {
    const deviceStoragePath = '/storage/emulated/0';
    if (path == deviceStoragePath) return 'Device';
    if (path.startsWith('$deviceStoragePath/')) {
      return 'Device${path.substring(deviceStoragePath.length)}';
    }
    return path;
  }

  @override
  Widget build(BuildContext context) {
    final downloadDirectory = _downloadDirectory;
    final httpEndpoint = _httpAddress == null || _httpPort == null
        ? 'Primary port: $_httpPrimaryPort (alternate $_httpAlternatePort)'
        : 'http://${_httpAddress!}:$_httpPort/';
    return Scaffold(
      appBar: AppBar(
        title: const Text('Old Phone HTTP Receiver'),
        actions: [
          IconButton(
            tooltip: 'App diagnostics',
            icon: const Icon(Icons.receipt_long_outlined),
            onPressed: () {
              Navigator.of(context).push(
                MaterialPageRoute<void>(
                  builder: (_) => const DiagnosticsLogPage(),
                ),
              );
            },
          ),
        ],
      ),
      body: SingleChildScrollView(
        padding: const EdgeInsets.all(24),
        child: Center(
          child: ConstrainedBox(
            constraints: const BoxConstraints(maxWidth: 520),
            child: Column(
              children: [
                const _ReceiverLogo(),
                const SizedBox(height: 16),
                Text(
                  _httpRunning ? 'HTTP Server Running' : 'Receiver Ready',
                  style: const TextStyle(
                    fontSize: 18,
                    fontWeight: FontWeight.bold,
                  ),
                ),
                const SizedBox(height: 8),
                Text(
                    'Shared folder: ${downloadDirectory == null ? 'Loading folder...' : _displayDownloadDirectory(downloadDirectory)}',
                  textAlign: TextAlign.center,
                ),
                const SizedBox(height: 4),
                const Text(
                  'VLC browses this folder and its subfolders. Choose the folder containing your videos, such as Movies or Downloads.',
                  textAlign: TextAlign.center,
                ),
                const SizedBox(height: 8),
                OutlinedButton.icon(
                  onPressed: _isChoosingDirectory
                      ? null
                      : _selectDownloadDirectory,
                  icon: const Icon(Icons.folder_open),
                  label: Text(
                    _isChoosingDirectory
                        ? 'Choosing folder...'
                        : 'Choose shared media folder',
                  ),
                ),
                const SizedBox(height: 12),
                Card(
                  child: Padding(
                    padding: const EdgeInsets.all(16),
                    child: Column(
                      crossAxisAlignment: CrossAxisAlignment.stretch,
                      children: [
                        Text(
                          'HTTP media server',
                          style: Theme.of(context).textTheme.titleLarge,
                        ),
                        const SizedBox(height: 8),
                        Text(_httpStatusText),
                        const SizedBox(height: 8),
                        SelectableText(httpEndpoint),
                        const Text(
                          'Supports HTTP Range streaming (206 Partial Content) for instant video seeking.',
                        ),
                        if (_httpUsername != null && _httpPassword != null) ...[
                          const SizedBox(height: 8),
                          SelectableText(
                            'Manager username: $_httpUsername\nManager PIN: $_httpPassword',
                          ),
                        ],
                        const SizedBox(height: 8),
                        const Text(
                          'Streaming and folder browsing at /files/ do not need a PIN. '
                          'Use the Manager PIN for download jobs and management. VLC can find this server under Local Network using UPnP/DLNA.\n\n'
                          'Send download jobs via POST /api/jobs (or .receiver/jobs). '
                          'Read battery and server status from /api/status (.receiver/status.json), '
                          'and browse or stream videos from /files/. '
                          'For Xiaomi/MIUI, allow Autostart and set Battery saver to No restrictions. '
                          'HTTP is unencrypted; use a trusted network.',
                          style: TextStyle(color: Colors.deepOrange),
                        ),
                        const SizedBox(height: 12),
                        FilledButton.icon(
                          onPressed: _httpBusy
                              ? null
                              : _httpRunning
                              ? _stopHttpServer
                              : _startHttpServer,
                          icon: Icon(
                            _httpRunning
                                ? Icons.stop_circle_outlined
                                : Icons.play_circle_outline,
                          ),
                          label: Text(
                            _httpBusy
                                ? 'Please wait...'
                                : _httpRunning
                                ? 'Stop HTTP server'
                                : 'Start HTTP server',
                          ),
                        ),
                      ],
                    ),
                  ),
                ),
              ],
            ),
          ),
        ),
      ),
    );
  }
}
