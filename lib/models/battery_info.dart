class BatteryInfo {
  const BatteryInfo({
    required this.level,
    required this.isCharging,
    required this.updatedAtMs,
  });

  final int level;
  final bool isCharging;
  final int updatedAtMs;

  static BatteryInfo? fromMap(Map<dynamic, dynamic>? map) {
    if (map == null) return null;
    final rawLevel = map['level'];
    final level = rawLevel is int
        ? rawLevel
        : int.tryParse(rawLevel?.toString() ?? '');
    if (level == null || level < 0 || level > 100) return null;
    final isCharging = map['isCharging'] == true;
    final rawTs = map['updatedAtMs'];
    final updatedAtMs = rawTs is int
        ? rawTs
        : int.tryParse(rawTs?.toString() ?? '') ?? 0;
    return BatteryInfo(
      level: level,
      isCharging: isCharging,
      updatedAtMs: updatedAtMs,
    );
  }
}
