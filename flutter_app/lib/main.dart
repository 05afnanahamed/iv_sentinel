import 'dart:async';
import 'dart:convert';

import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:http/http.dart' as http;
import 'package:shared_preferences/shared_preferences.dart';
import 'package:vibration/vibration.dart';
import 'package:webview_flutter/webview_flutter.dart';

void main() => runApp(const IVApp());

class IVApp extends StatelessWidget {
  const IVApp({super.key});
  @override
  Widget build(BuildContext context) => MaterialApp(
        title: 'IV-Sentinel',
        debugShowCheckedModeBanner: false,
        theme: ThemeData.dark(useMaterial3: true),
        home: const Home(),
      );
}

const kDefaultUrl = 'http://192.168.137.1:5000';

const Map<String, Color> kStateColor = {
  'HEALTHY': Color(0xFF15803D),
  'SOILING_SUSPECTED': Color(0xFFB45309),
  'DEW_RISK_HOLD': Color(0xFF1D4ED8),
  'SHADE_DETECTED': Color(0xFF52525B),
  'SERIES_RESISTANCE': Color(0xFFB91C1C),
  'WIRING_OR_LOAD_FAULT': Color(0xFFB91C1C),
  'UNCERTAIN': Color(0xFF6B7280),
};

String fmt(dynamic v, [int d = 1]) {
  if (v == null) return '-';
  if (v is num) return v.toStringAsFixed(d);
  return v.toString();
}

class Home extends StatefulWidget {
  const Home({super.key});
  @override
  State<Home> createState() => _HomeState();
}

class _HomeState extends State<Home> {
  final TextEditingController _ctrl = TextEditingController(text: kDefaultUrl);
  final WebViewController _web = WebViewController()
    ..setJavaScriptMode(JavaScriptMode.unrestricted);
  Timer? _timer;
  int _lastAlert = -1;
  bool _ok = false;
  Map<String, dynamic>? _d;

  @override
  void initState() {
    super.initState();
    _init();
  }

  @override
  void dispose() {
    _timer?.cancel();
    _ctrl.dispose();
    super.dispose();
  }

  Future<void> _init() async {
    final p = await SharedPreferences.getInstance();
    _ctrl.text = p.getString('server_url') ?? kDefaultUrl;
    await _connect();
  }

  String get _base => _ctrl.text.trim().replaceAll(RegExp(r'/+$'), '');

  Future<void> _connect() async {
    final p = await SharedPreferences.getInstance();
    await p.setString('server_url', _base);
    _lastAlert = -1;
    _web.loadRequest(Uri.parse('$_base/'));
    _timer?.cancel();
    _timer = Timer.periodic(const Duration(seconds: 1), (_) => _poll());
    _poll();
  }

  Future<void> _poll() async {
    try {
      final r = await http
          .get(Uri.parse('$_base/api/state'))
          .timeout(const Duration(seconds: 2));
      if (r.statusCode != 200) throw Exception('http ${r.statusCode}');
      final d = jsonDecode(r.body) as Map<String, dynamic>;
      final id = ((d['automation']?['last_alert_id']) ?? 0) as int;
      if (_lastAlert == -1) {
        _lastAlert = id;
      } else if (id > _lastAlert) {
        _lastAlert = id;
        _alert(d['status']?['st']?.toString() ?? '?');
      }
      if (mounted) setState(() { _d = d; _ok = true; });
    } catch (_) {
      if (mounted) setState(() => _ok = false);
    }
  }

  Future<void> _alert(String st) async {
    HapticFeedback.heavyImpact();
    try {
      Vibration.vibrate(duration: 800);
    } catch (_) {}
    if (mounted) {
      ScaffoldMessenger.of(context)
          .showSnackBar(SnackBar(content: Text('ALERT: $st')));
    }
  }

  Future<void> _cmd(String c) async {
    try {
      await http
          .post(Uri.parse('$_base/api/cmd'),
              headers: {'Content-Type': 'application/json'},
              body: jsonEncode({'cmd': c}))
          .timeout(const Duration(seconds: 2));
      if (mounted) {
        ScaffoldMessenger.of(context)
            .showSnackBar(SnackBar(content: Text('Sent $c')));
      }
    } catch (_) {
      if (mounted) {
        ScaffoldMessenger.of(context)
            .showSnackBar(SnackBar(content: Text('Failed: $c')));
      }
    }
  }

  Widget _metric(String label, dynamic v, [int d = 1]) => Container(
        width: 104,
        padding: const EdgeInsets.all(8),
        decoration: BoxDecoration(
            color: const Color(0xFF1E1E1E),
            borderRadius: BorderRadius.circular(10)),
        child: Column(children: [
          Text(fmt(v, d),
              style: const TextStyle(fontSize: 18, fontWeight: FontWeight.bold)),
          Text(label, style: const TextStyle(fontSize: 11, color: Colors.grey)),
        ]),
      );

  @override
  Widget build(BuildContext context) {
    final s = _d?['status'] as Map<String, dynamic>?;
    final a = _d?['automation'] as Map<String, dynamic>?;
    final t = _d?['active_ticket'] as Map<String, dynamic>?;
    final st = s?['st']?.toString() ?? 'WAITING';
    return Scaffold(
      body: SafeArea(
        child: ListView(
          padding: const EdgeInsets.all(8),
          children: [
            Row(children: [
              Expanded(
                child: TextField(
                  controller: _ctrl,
                  keyboardType: TextInputType.url,
                  decoration: const InputDecoration(
                      labelText: 'Server URL', isDense: true),
                ),
              ),
              const SizedBox(width: 8),
              ElevatedButton(onPressed: _connect, child: const Text('Connect')),
            ]),
            const SizedBox(height: 6),
            Row(children: [
              Icon(Icons.circle, size: 12, color: _ok ? Colors.green : Colors.red),
              const SizedBox(width: 6),
              Text(_ok
                  ? 'API ok | MQTT ${a?['mqtt_connected'] == true ? 'connected' : 'disconnected'}'
                  : 'API unreachable'),
            ]),
            const SizedBox(height: 6),
            Container(
              padding: const EdgeInsets.all(14),
              decoration: BoxDecoration(
                  color: kStateColor[st] ?? Colors.grey.shade800,
                  borderRadius: BorderRadius.circular(12)),
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text('${s?['source'] ?? 'real'}  |  gate: ${s?['gate'] ?? '-'}',
                      style: const TextStyle(fontSize: 12)),
                  Text(st,
                      style: const TextStyle(
                          fontSize: 24, fontWeight: FontWeight.bold)),
                  Text(s?['adv']?.toString() ?? 'Waiting for data...'),
                ],
              ),
            ),
            const SizedBox(height: 8),
            Wrap(spacing: 8, runSpacing: 8, children: [
              _metric('Power mW', s?['p_mw'], 0),
              _metric('Loss %', s?['loss_pct']),
              _metric('Ref ratio', s?['ref_r'], 2),
              _metric('LDR ratio', s?['ldr_r'], 2),
              _metric('Panel C', s?['tp_c']),
              _metric('Ambient C', s?['ta_c']),
              _metric('RH %', s?['rh'], 0),
              _metric('Dew margin C', s?['dm_c']),
              _metric('Mismatch %', s?['mis_pct']),
            ]),
            const SizedBox(height: 8),
            Container(
              padding: const EdgeInsets.all(10),
              decoration: BoxDecoration(
                  color: const Color(0xFF1E1E1E),
                  borderRadius: BorderRadius.circular(10)),
              child: Text(
                'Auto: ${a?['auto_mode'] == true ? 'ON (dry-run)' : 'OFF'}\n'
                'Avoided cleans: ${a?['avoided_dispatches'] ?? 0}   '
                'MQTT saved: ${a?['msgs_saved'] ?? 0}\n'
                'Ticket: ${t == null ? 'none' : '${t['id']} @ ${t['pb_mw']} mW'}\n'
                'Last: ${a?['last_event'] ?? '-'}',
              ),
            ),
            Wrap(spacing: 8, children: [
              ElevatedButton(
                  onPressed: () => _cmd('VERIFY'),
                  child: const Text('Verify Cleaning')),
              ElevatedButton(
                  onPressed: () => _cmd('RESCAN'), child: const Text('Rescan')),
              ElevatedButton(
                  onPressed: () => _cmd('COMMISSION'),
                  child: const Text('Commission')),
              ElevatedButton(
                  onPressed: () => _cmd('TOGGLE_AUTO'),
                  child: const Text('Toggle Auto')),
            ]),
            const SizedBox(height: 8),
            SizedBox(height: 460, child: WebViewWidget(controller: _web)),
          ],
        ),
      ),
    );
  }
}