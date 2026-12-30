// Run: the environment points at the fake Appwrite below.
//   APPWRITE_ENDPOINT=http://127.0.0.1:8899/v1 APPWRITE_FUNCTION_PROJECT_ID=p \
//   APPWRITE_API_KEY=k DB_ID=d STORE_BOOKS_COLLECTION=books \
//   USER_LIBRARY_COLLECTION=lib TRANSACTIONS_COLLECTION=tx DB_GIFTS=gifts \
//   GOOGLE_SERVICE_ACCOUNT_JSON=x GOOGLE_PLAY_PACKAGE_NAME=com.x dart test
import 'dart:convert';
import 'dart:io';

import 'package:test/test.dart';
import 'package:verify_google_purchase/main.dart' as f;

class Res {
  dynamic json(Object o, [int code = 200]) => (code, o as Map);
}

class Req {
  Req(this.body);
  final Object body;
}

class Ctx {
  Ctx(Object body) : req = Req(body);
  final Req req;
  final res = Res();
  final said = <String>[];
  void log(Object o) => said.add('$o');
  void error(Object o) => said.add('$o');
}

void main() {
  if (Platform.environment['DB_ID'] == null) return;
  late HttpServer srv;
  late Map<String, Map<String, Map<String, dynamic>>> db;
  late Map<String, dynamic> google;
  var used = 0, down = false;

  setUp(() async {
    db = {
      'books': {
        'cheap': {'title': 'c', 'price': 200},
        'dear': {'title': 'd', 'price': 2500},
        'own': {'title': 'o', 'price': 2500, 'google_play_product_id': 'x1'},
      },
      'lib': {},
      'tx': {},
      'gifts': {
        for (final g in ['g1', 'g2'])
          g: {
            'status': 'pending_payment', 'sender_id': 'ali', 'price': 200, //
            'book_id': 'cheap', 'recipient_id': 'mona',
          },
      },
    };
    google = {'purchaseState': 0, 'consumptionState': 0};
    used = 0;
    down = false;
    f.askGoogle = (c, {required purchaseToken, required productId}) async =>
        down
            ? {'valid': false, 'reason': '403', 'ours': true}
            : {'valid': true, 'purchaseData': google};
    f.useUp = (c, {required purchaseToken, required productId}) async => used++;
    var next = 0;
    srv = await HttpServer.bind('127.0.0.1', 8899);
    srv.listen((r) async {
      final raw = await utf8.decodeStream(r);
      final body = raw.isEmpty ? {} : jsonDecode(raw) as Map;
      final p = r.uri.pathSegments;
      void say(int code, Object o) {
        r.response
          ..statusCode = code
          ..headers.contentType = ContentType.json
          ..write(jsonEncode(o))
          ..close();
      }

      Map<String, dynamic> doc(String col, String id) => {
            r'$id': id, r'$collectionId': col, r'$databaseId': 'd', //
            r'$createdAt': '', r'$updatedAt': '', r'$permissions': [], //
            r'$sequence': 1, ...db[col]![id]!,
          };
      if (p[1] == 'account') {
        final u = r.headers.value('x-appwrite-jwt')!;
        return say(200, {
          r'$id': u, r'$createdAt': '', r'$updatedAt': '', 'name': u, //
          'registration': '', 'status': true, 'labels': [], //
          'passwordUpdate': '', 'email': '', 'phone': '', //
          'emailVerification': true, 'phoneVerification': false, 'mfa': false,
          'prefs': {}, 'targets': [], 'accessedAt': '',
        });
      }
      final col = p[4];
      if (p.length == 6 && r.method == 'GET') {
        final l = [
          for (final id in db[col]!.keys)
            if (r.uri.query.contains('${db[col]![id]!['user_id']}'))
              doc(col, id),
        ];
        return say(200, {'total': l.length, 'documents': l});
      }
      if (r.method == 'POST') {
        var id = '${body['documentId']}';
        if (id == 'unique()' || col == 'lib') id = 'n${next++}';
        if (db[col]!.containsKey(id)) {
          return say(409, {'message': 'exists', 'code': 409});
        }
        db[col]![id] = Map<String, dynamic>.from(body['data'] as Map);
        return say(201, doc(col, id));
      }
      final id = p[6];
      if (!db[col]!.containsKey(id)) {
        return say(404, {'message': 'none', 'code': 404});
      }
      if (r.method == 'PATCH') {
        db[col]![id]!.addAll(Map<String, dynamic>.from(body['data'] as Map));
      }
      if (r.method == 'DELETE') {
        db[col]!.remove(id);
        return say(204, {});
      }
      say(200, doc(col, id));
    });
  });
  tearDown(() => srv.close(force: true));

  Future<int> buy(
    String who,
    String book, {
    String product = 'book_tier_1',
    String token = 'token-000000000000000001',
    String gift = '',
  }) async {
    final c = Ctx(jsonEncode({
      'purchase_token': token, 'product_id': product, 'book_id': book, //
      'jwt': who, if (gift.isNotEmpty) 'gift_id': gift,
    }));
    final (int, Map) r = await f.main(c);
    if (r.$1 == 500) fail(c.said.join('\n'));
    expect(c.said.join(), isNot(contains('"jwt"')));
    return r.$1;
  }

  List shelf(String who) => [
        for (final l in db['lib']!.values)
          if (l['user_id'] == who) ...l['books'] as List,
      ];

  test('a purchase gives its book once, and asking again is harmless',
      () async {
    expect(await buy('ali', 'cheap'), 200);
    google['consumptionState'] = 1;
    expect(await buy('ali', 'cheap'), 200);
    expect(shelf('ali'), ['cheap']);
    expect(db['tx'], hasLength(1));
    expect(db['tx']!.values.single['total_price'], 200);
  });

  test('one purchase does not pay twice', () async {
    db['books']!['cheap2'] = {'title': 'c', 'price': 250};
    expect(await buy('ali', 'cheap'), 200);
    expect(await buy('ali', 'cheap2'), 409);
    expect(await buy('omar', 'cheap'), 409);
    expect(await buy('ali', 'cheap', gift: 'g1'), 409);
    expect(shelf('ali'), ['cheap']);
    expect(shelf('omar'), isEmpty);
    expect(db['tx'], hasLength(1));
    expect(db['gifts']!['g1']!['status'], 'pending_payment');
  });

  test('used up before there were claims', () async {
    google['consumptionState'] = 1;
    expect(await buy('ali', 'cheap'), 409);
    expect(db['tx'], isEmpty);
  });

  test('the product has to pay for the book', () async {
    expect(await buy('ali', 'dear'), 403);
    expect(await buy('ali', 'dear', product: 'audio_049'), 403);
    expect(await buy('ali', 'own', product: 'x1'), 200);
    expect(await buy('ali', 'dear', product: 'book_tier_7', token: 'z' * 24),
        200);
    expect(shelf('ali'), ['own', 'dear']);
  });

  test('nothing on trust when Google cannot be asked', () async {
    down = true;
    expect(await buy('ali', 'cheap'), 503);
    expect(shelf('ali'), isEmpty);
    expect(used, 0);
  });

  test("somebody else's purchase", () async {
    google['obfuscatedExternalAccountId'] = f.buyerMark('ali');
    expect(await buy('omar', 'cheap'), 403);
    expect(await buy('ali', 'cheap'), 200);
  });

  test('a gift: once, to one, and never also for oneself', () async {
    expect(await buy('omar', 'cheap', gift: 'g1'), 403);
    expect(db['tx'], isEmpty);
    expect(await buy('ali', 'cheap', gift: 'g1'), 200);
    expect(db['gifts']!['g1']!['status'], 'delivered');
    expect(await buy('ali', 'cheap', gift: 'g1'), 200);
    expect(await buy('ali', 'cheap', gift: 'g2'), 409);
    expect(await buy('ali', 'cheap'), 409);
    expect(shelf('ali'), isEmpty);
    expect(db['tx'], hasLength(1));
  });
}
