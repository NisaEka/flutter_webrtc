import 'dart:convert';
import 'package:flutter/foundation.dart' show kIsWeb;
import 'package:socket_io_client/socket_io_client.dart' as IO;
import 'dart:html' as html; // only for Web

typedef OnMessageCallback = void Function(String tag, dynamic msg);
typedef OnCloseCallback = void Function(int code, String reason);
typedef OnOpenCallback = void Function();

const CLIENT_ID_EVENT = 'client-id-event';
const OFFER_EVENT = 'offer-event';
const ANSWER_EVENT = 'answer-event';
const ICE_CANDIDATE_EVENT = 'ice-candidate-event';

class SimpleWebSocket {
  final String url;

  // Callbacks
  OnOpenCallback? onOpen;
  OnMessageCallback? onMessage;
  OnCloseCallback? onClose;

  // Internal
  IO.Socket? _socket; // Mobile
  html.WebSocket? _webSocket; // Web

  SimpleWebSocket(this.url);

  Future<void> connect() async {
    if (kIsWeb) {
      _connectWeb();
    } else {
      _connectMobile();
    }
  }

  void _connectWeb() {
    try {
      _webSocket = html.WebSocket(url);

      _webSocket!.onOpen.listen((event) {
        print('WebSocket connected (Web)');
        onOpen?.call();
      });

      _webSocket!.onMessage.listen((event) {
        try {
          final data = jsonDecode(event.data);
          final tag = data['event'] ?? 'message';
          final msg = data['data'];
          onMessage?.call(tag, msg);
        } catch (e) {
          print('WebSocket parse error: $e');
        }
      });

      _webSocket!.onClose.listen((event) {
        onClose?.call(event.code ?? 1000, 'closed');
      });

      _webSocket!.onError.listen((event) {
        print('WebSocket error: $event');
        onClose?.call(500, 'error');
      });
    } catch (e) {
      onClose?.call(500, e.toString());
    }
  }

  void _connectMobile() {
    try {
      _socket = IO.io(url, <String, dynamic>{
        'transports': ['websocket'],
        'autoConnect': true,
      });

      _socket!.on('connect', (_) {
        print('Socket.IO connected (Mobile)');
        onOpen?.call();
      });

      _socket!.on(CLIENT_ID_EVENT, (data) => onMessage?.call(CLIENT_ID_EVENT, data));
      _socket!.on(OFFER_EVENT, (data) => onMessage?.call(OFFER_EVENT, data));
      _socket!.on(ANSWER_EVENT, (data) => onMessage?.call(ANSWER_EVENT, data));
      _socket!.on(ICE_CANDIDATE_EVENT, (data) => onMessage?.call(ICE_CANDIDATE_EVENT, data));

      _socket!.on('disconnect', (reason) {
        print('Socket.IO disconnected: $reason');
        onClose?.call(0, reason ?? 'disconnect');
      });

      _socket!.on('connect_error', (e) {
        print('Socket.IO connect error: $e');
        onClose?.call(500, e.toString());
      });
    } catch (e) {
      onClose?.call(500, e.toString());
    }
  }

  void send(String event, dynamic data) {
    if (kIsWeb) {
      final payload = jsonEncode({'event': event, 'data': data});
      _webSocket?.send(payload);
      print('WebSocket sent: $payload');
    } else {
      _socket?.emit(event, data);
      print('Socket.IO sent: $event - $data');
    }
  }

  void close() {
    if (kIsWeb) {
      _webSocket?.close();
    } else {
      _socket?.disconnect();
      _socket?.close();
    }
  }
}
