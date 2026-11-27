import 'dart:io';

bool isPrivateLanIp(InternetAddress addr) {
  final p = addr.rawAddress;
  if (p.length != 4) return false;
  if (p[0] == 10) return true; // 10.0.0.0/8
  if (p[0] == 192 && p[1] == 168) return true; // 192.168.0.0/16
  if (p[0] == 172 && p[1] >= 16 && p[1] <= 31) return true; // 172.16.0.0/12
  return false;
}

Future<List<InternetAddress>> getBroadcastTargets() async {
  final targets = <String, InternetAddress>{
    '255.255.255.255': InternetAddress('255.255.255.255'),
  };
  try {
    final interfaces = await NetworkInterface.list(
      type: InternetAddressType.IPv4,
      includeLoopback: false,
    );
    for (final iface in interfaces) {
      for (final addr in iface.addresses) {
        if (!isPrivateLanIp(addr)) continue;
        final p = addr.rawAddress;
        final directed = '${p[0]}.${p[1]}.${p[2]}.255';
        targets[directed] = InternetAddress(directed);
      }
    }
  } catch (_) {}
  return targets.values.toList();
}
