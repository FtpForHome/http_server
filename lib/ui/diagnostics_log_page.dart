import 'dart:async';

import 'package:flutter/services.dart';
import 'package:material_ui/material_ui.dart';

import '../services/diagnostics_log_service.dart';

class DiagnosticsLogPage extends StatefulWidget {
  const DiagnosticsLogPage({super.key});

  @override
  State<DiagnosticsLogPage> createState() => _DiagnosticsLogPageState();
}

class _DiagnosticsLogPageState extends State<DiagnosticsLogPage> {
  final ScrollController _scrollController = ScrollController();
  Timer? _refreshTimer;
  String _logs = '';
  String? _error;
  bool _loading = true;
  bool _reading = false;

  @override
  void initState() {
    super.initState();
    _loadLogs();
    _refreshTimer = Timer.periodic(
      const Duration(seconds: 5),
      (_) => _loadLogs(),
    );
  }

  @override
  void dispose() {
    _refreshTimer?.cancel();
    _scrollController.dispose();
    super.dispose();
  }

  Future<void> _loadLogs() async {
    if (_reading) return;
    _reading = true;
    try {
      final logs = await DiagnosticsLogService.readLogs();
      if (!mounted) return;
      setState(() {
        _logs = logs;
        _error = null;
        _loading = false;
      });
      WidgetsBinding.instance.addPostFrameCallback((_) {
        if (_scrollController.hasClients) {
          _scrollController.jumpTo(_scrollController.position.maxScrollExtent);
        }
      });
    } on PlatformException catch (error) {
      if (!mounted) return;
      setState(() {
        _error = error.message ?? error.code;
        _loading = false;
      });
    } on MissingPluginException catch (error) {
      if (!mounted) return;
      setState(() {
        _error = error.message;
        _loading = false;
      });
    } finally {
      _reading = false;
    }
  }

  Future<void> _copyLogs() async {
    if (_logs.isEmpty) return;
    try {
      await Clipboard.setData(ClipboardData(text: _logs));
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Logs copied to clipboard.')),
      );
    } on PlatformException catch (error) {
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        SnackBar(content: Text('Could not copy logs: ${error.message}')),
      );
    }
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: const Text('App diagnostics'),
        actions: [
          IconButton(
            tooltip: 'Refresh logs',
            onPressed: _loadLogs,
            icon: const Icon(Icons.refresh),
          ),
          IconButton(
            tooltip: 'Copy logs',
            onPressed: _logs.isEmpty ? null : _copyLogs,
            icon: const Icon(Icons.copy),
          ),
        ],
      ),
      body: Column(
        children: [
          const Padding(
            padding: EdgeInsets.fromLTRB(16, 12, 16, 8),
            child: Text(
              'Logs include native HTTP server lifecycle and download-job events. '
              'The list refreshes automatically. '
              'Copy the logs and paste them into your debugging conversation.',
            ),
          ),
          if (_error != null)
            MaterialBanner(
              content: Text('Could not load diagnostics: $_error'),
              actions: [
                TextButton(onPressed: _loadLogs, child: const Text('Retry')),
              ],
            ),
          Expanded(
            child: _loading
                ? const Center(child: CircularProgressIndicator())
                : _logs.isEmpty
                ? const Center(
                    child: Text('No diagnostic events recorded yet.'),
                  )
                : SingleChildScrollView(
                    controller: _scrollController,
                    padding: const EdgeInsets.all(16),
                    child: SelectableText(
                      _logs,
                      style: const TextStyle(
                        fontFamily: 'monospace',
                        fontSize: 12,
                      ),
                    ),
                  ),
          ),
        ],
      ),
    );
  }
}
