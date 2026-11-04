import 'dart:convert';

import 'package:drift/drift.dart';
import 'package:matrix/matrix.dart';
import 'package:matrix_dart_sdk_drift_db/matrix_dart_sdk_drift_db.dart';
import 'package:matrix_dart_sdk_drift_db/schema/schema.dart';

part 'database.g.dart';

@DriftDatabase(tables: [
  ClientData,
  ToDeviceQueue,
  AccountData,
  RoomData,
  PreloadRoomState,
  NonPreloadRoomState,
  RoomAccountData,
  EventData,
  TimelineFragmentData,
  RoomMembers,
  InboundGroupSession,
  OutboundGroupSessionData,
  SSSSCacheData,
  OlmSessionData,
  SeenDeviceId,
  SeenPublicKey,
  UserDeviceKey,
  UserDeviceKeyInfo,
  DeviceKeysListTable,
  LastSentOlmMessage,
  UserCrossSigningKey,
  PresenceData,
  CachedProfileData,
  CustomCacheData,
  ReadReceiptStateData,
])
class MatrixSdkDriftDBImplementation extends _$MatrixSdkDriftDBImplementation {
  MatrixSdkDriftDBImplementation(super.e);

  @override
  int get schemaVersion => 6;

  @override
  MigrationStrategy get migration {
    return MigrationStrategy(
      onCreate: (Migrator m) async {
        await m.createAll();
      },
      onUpgrade: (Migrator m, int from, int to) async {
        if (from < 2) {
          await m.createTable(cachedProfileData);
        }

        if (from < 3) {
          await m.addColumn(clientData, clientData.wellKnown);
        }

        if (from < 4) {
          await m.alterTable(TableMigration(nonPreloadRoomState, newColumns: [
            nonPreloadRoomState.stateKey
          ], columnTransformer: {
            nonPreloadRoomState.stateKey: const Constant("")
          }));

          await m.alterTable(TableMigration(preloadRoomState, newColumns: [
            preloadRoomState.stateKey
          ], columnTransformer: {
            preloadRoomState.stateKey: const Constant("")
          }));
        }

        if (from < 5) {
          await m.addColumn(clientData, clientData.oidcClientId);
          await m.createTable(customCacheData);
          await m.createTable(readReceiptStateData);
        }

        if (from < 6) {
          await m.createTable(deviceKeysListTable);
          await m.createTable(lastSentOlmMessage);
        }
      },
      beforeOpen: (details) async {
        if (!details.hadUpgrade || details.versionBefore == null) {
          return;
        }

        if (details.versionBefore! < 4) {
          print("Migrating room state storage");
          await migrateNonPreloadRoomStatesStateKey();
          await migratePreloadRoomStatesStateKey();
          print("Finished migrating room state storage");
        }

        if (details.versionBefore! < 6) {
          await migrateUserKeys();
        }
      },
    );
  }

  Future<void> migratePreloadRoomStatesStateKey() async {
    var states = await (select(preloadRoomState)).get();
    await delete(preloadRoomState).go();
    for (var state in states) {
      var content = jsonDecode(state.content) as Map<String, dynamic>;
      for (var key in content.keys) {
        final stateKey = key;
        final stateBody = content[key];

        await into(preloadRoomState).insertOnConflictUpdate(
            PreloadRoomStateCompanion.insert(
                roomId: state.roomId,
                type: state.type,
                stateKey: stateKey,
                content: jsonEncode(stateBody)));
      }
    }
  }

  Future<void> migrateNonPreloadRoomStatesStateKey() async {
    var states = await (select(nonPreloadRoomState)).get();
    await delete(nonPreloadRoomState).go();
    for (var state in states) {
      var content = jsonDecode(state.content) as Map<String, dynamic>;
      for (var key in content.keys) {
        final stateKey = key;
        final stateBody = content[key];

        await into(nonPreloadRoomState).insertOnConflictUpdate(
            NonPreloadRoomStateCompanion.insert(
                roomId: state.roomId,
                type: state.type,
                stateKey: stateKey,
                content: jsonEncode(stateBody)));
      }
    }
  }

  Future<void> migrateUserKeys() async {
    var client = Client("migrationclient",
        database: MatrixSdkDriftDatabase(this, "migrationclient"));

    var userDeviceKeys = await (select(userDeviceKey)).get();
    var keyInfo = await (select(userDeviceKeyInfo)).get();
    var userCrossSigningKeys = await (select(userCrossSigningKey)).get();

    for (var entry in userDeviceKeys) {
      if (entry.lastSentMessage.isNotEmpty) {
        await into(lastSentOlmMessage).insertOnConflictUpdate(
            LastSentOlmMessageCompanion.insert(
                userId: entry.userId,
                deviceId: entry.deviceId,
                event: entry.lastSentMessage));
      }
    }

    var userIds = userDeviceKeys.map((i) => i.userId).toSet();

    for (var userId in userIds) {
      print("Migrating Keys for user: $userId");

      bool outdated = keyInfo.any((i) => i.userId == userId && i.outdated);

      List<Map<String, dynamic>> childEntries = List.empty(growable: true);
      for (var key in userDeviceKeys.where((i) => i.userId == userId)) {
        var item = {
          "content": key.content,
          "device_id": key.deviceId,
          "verified": key.verified,
          "blocked": key.blocked,
          "last_active": key.lastActive
        };

        childEntries.add(item);
      }

      List<Map<String, dynamic>> crossSigningEntries =
          List.empty(growable: true);

      for (var key in userCrossSigningKeys.where((i) => i.userId == userId)) {
        var item = {
          "content": key.content,
          "public_key": key.publicKey,
          "verified": key.verified,
          "blocked": key.blocked,
        };

        crossSigningEntries.add(item);
      }

      await into(deviceKeysListTable).insertOnConflictUpdate(
          DeviceKeysListTableCompanion.insert(
              userId: userId,
              keys: jsonEncode(DeviceKeysList.fromDbJson({
                "client_id": client.id,
                "user_id": userId,
                "outdated": outdated,
              }, childEntries, crossSigningEntries, client,
                  skipSignatureCheck: true))));
    }


    await delete(userDeviceKey).go();
    await delete(userDeviceKeyInfo).go();
    await delete(userCrossSigningKey).go();
  }
}
