import 'dart:async';
import 'package:flutter/foundation.dart'; // for kIsWeb
import 'package:flutter_webrtc/flutter_webrtc.dart';
import 'device_info.dart';
import 'turn.dart';
import 'websocket.dart';

enum SignalingState {
  CallStateNew,
  CallStateRinging,
  CallStateInvite,
  CallStateConnected,
  CallStateBye,
  ConnectionOpen,
  ConnectionClosed,
  ConnectionError,
}

/// Callbacks
typedef SignalingStateCallback = void Function(SignalingState state);
typedef StreamStateCallback = void Function(MediaStream stream);
typedef OtherEventCallback = void Function(dynamic event);
typedef DataChannelMessageCallback = void Function(
    RTCDataChannel dc, RTCDataChannelMessage data);
typedef DataChannelCallback = void Function(RTCDataChannel dc);

class Signaling {
  final String _host;
  final int _port = 3000;

  late SimpleWebSocket _socket;
  late RTCPeerConnection peerConnection;
  late RTCDataChannel dataChannel;
  late MediaStream _localStream;
  List<MediaStream> _remoteStreams = [];
  List<RTCIceCandidate> _remoteCandidates = [];
  Map<String, dynamic>? _turnCredential;

  // Callbacks
  SignalingStateCallback? onStateChange;
  StreamStateCallback? onLocalStream;
  StreamStateCallback? onAddRemoteStream;
  StreamStateCallback? onRemoveRemoteStream;
  OtherEventCallback? onPeersUpdate;
  OtherEventCallback? onEventUpdate;
  DataChannelMessageCallback? onDataChannelMessage;
  DataChannelCallback? onDataChannel;

  Map<String, dynamic> _iceServers = {
    'iceServers': [
      {'urls': 'stun:stun.l.google.com:19302'},
    ]
  };

  final Map<String, dynamic> _config = {
    'mandatory': {},
    'optional': [
      {'DtlsSrtpKeyAgreement': true},
    ],
  };

  final Map<String, dynamic> _constraints = {
    'mandatory': {
      'OfferToReceiveAudio': true,
      'OfferToReceiveVideo': true,
    },
    'optional': [],
  };

  final Map<String, dynamic> _dcConstraints = {
    'mandatory': {
      'OfferToReceiveAudio': false,
      'OfferToReceiveVideo': false,
    },
    'optional': [],
  };

  Signaling(this._host );

  /// Connect to WebSocket and setup ICE servers
  Future<void> connect() async {
    // For Web use ws://, Mobile use http://
    final url = kIsWeb ? 'ws://$_host:$_port/socket.io' : 'http://$_host:$_port';
    _socket = SimpleWebSocket(url);

    // TURN only on mobile (not supported on Web)
    if (!kIsWeb && _turnCredential == null) {
      try {
        final turn = await getTurnCredential(_host, _port);
        _turnCredential = Map<String, dynamic>.from(turn);

        _iceServers = {
          'iceServers': [
            {
              'urls': _turnCredential!['uris'][0],
              'username': _turnCredential!['username'],
              'credential': _turnCredential!['password'],
            },
          ]
        };
      } catch (e) {
        print('TURN fetch failed: $e');
      }
    }

    _socket.onOpen = () {
      onStateChange?.call(SignalingState.ConnectionOpen);
      print({'name': DeviceInfo.label, 'user_agent': DeviceInfo.userAgent});
    };

    _socket.onMessage = (tag, message) => onMessage(tag, message);
    _socket.onClose = (int code, String reason) {
      onStateChange?.call(SignalingState.ConnectionClosed);
    };

    await _socket.connect();
  }

  /// Close all streams and connections
  void close() {
    _localStream.dispose();
    peerConnection.close();
    _socket.close();
    _remoteStreams.clear();
    _remoteCandidates.clear();
  }

  void switchCamera() {
    _localStream.getVideoTracks().first.switchCamera();
  }

  /// Create local media stream
  Future<MediaStream> createStream(String media, bool userScreen) async {
    final mediaConstraints = {
      'audio': true,
      'video': {
        'mandatory': {
          'minWidth': '640',
          'minHeight': '480',
          'minFrameRate': '30',
        },
        'facingMode': 'user',
        'optional': [],
      },
    };

    _localStream = userScreen
        ? await navigator.getDisplayMedia(mediaConstraints)
        : await navigator.getUserMedia(mediaConstraints);

    onLocalStream?.call(_localStream);
    return _localStream;
  }

  /// Invite peer
  Future<void> invite(String peerId, String media, bool useScreen) async {
    onStateChange?.call(SignalingState.CallStateNew);

    peerConnection =
    await _createPeerConnection(peerId, media, useScreen, isHost: true);

    if (media == 'data') await _createDataChannel(peerId, peerConnection);

    await _createOffer(peerId, peerConnection, media);
  }

  /// Hangup
  Future<void> bye() async {
    _localStream.dispose();
    dataChannel.close();
    peerConnection.close();
    onStateChange?.call(SignalingState.CallStateBye);
    _remoteCandidates.clear();
  }

  /// Handle incoming signaling messages
  void onMessage(String tag, dynamic message) async {
    switch (tag) {
      case OFFER_EVENT:
        final id = 'caller';
        final description = message;
        peerConnection = await _createPeerConnection(id, 'call', false);
        await peerConnection.setRemoteDescription(
            RTCSessionDescription(description['sdp'], description['type']));
        await _createAnswer(id, peerConnection, 'call');
        break;

      case ANSWER_EVENT:
        await peerConnection.setRemoteDescription(
            RTCSessionDescription(message['sdp'], message['type']));
        break;

      case ICE_CANDIDATE_EVENT:
        if (message != null) {
          final candidate = RTCIceCandidate(
              message['candidate'], message['sdpMid'], message['sdpMLineIndex']);
          peerConnection.addCandidate(candidate);
        }
        break;

      case CLIENT_ID_EVENT:
        onEventUpdate?.call({'clientId': 'Id: $message'});
        break;
    }
  }

  /// Private helper: create peer connection
  Future<RTCPeerConnection> _createPeerConnection(
      String id, String media, bool userScreen,
      {bool isHost = false}) async {
    if (media != 'data') await createStream(media, userScreen);

    final pc = await createPeerConnection(_iceServers, _config);
    if (media != 'data') pc.addStream(_localStream);

    pc.onIceCandidate = (candidate) {
      if (candidate != null) {
        _send(ICE_CANDIDATE_EVENT, {
          'isHost': isHost,
          'candidate': {
            'sdpMLineIndex': candidate.sdpMLineIndex ?? 0,
            'sdpMid': candidate.sdpMid,
            'candidate': candidate.candidate,
          }
        });
      }
    };

    _localStream.getAudioTracks().first.enableSpeakerphone(true);

    pc.onIceConnectionState = (state) {
      if (state == RTCIceConnectionState.RTCIceConnectionStateClosed ||
          state == RTCIceConnectionState.RTCIceConnectionStateFailed) {
        bye();
      }
    };

    pc.onAddStream = (stream) => onAddRemoteStream?.call(stream);
    pc.onRemoveStream = (stream) {
      onRemoveRemoteStream?.call(stream);
      _remoteStreams.removeWhere((it) => it.id == stream.id);
    };
    pc.onDataChannel = (channel) => _addDataChannel(id, channel);

    return pc;
  }

  /// Private: create or attach data channel
  void _addDataChannel(String id, RTCDataChannel channel) {
    channel.onDataChannelState = (_) {};
    channel.onMessage = (data) => onDataChannelMessage?.call(channel, data);
    dataChannel = channel;
    onDataChannel?.call(channel);
  }

  Future<void> _createDataChannel(String id, RTCPeerConnection pc,
      {String label = 'fileTransfer'}) async {
    final channel = await pc.createDataChannel(label, RTCDataChannelInit());
    _addDataChannel(id, channel);
  }

  Future<void> _createOffer(
      String id, RTCPeerConnection pc, String media) async {
    final constraints = media == 'data' ? _dcConstraints : _constraints;
    final s = await pc.createOffer(constraints);
    await pc.setLocalDescription(s);
    _send(OFFER_EVENT, {
      'peerId': id,
      'description': {'sdp': s.sdp, 'type': s.type}
    });
  }

  Future<void> _createAnswer(
      String id, RTCPeerConnection pc, String media) async {
    final constraints = media == 'data' ? _dcConstraints : _constraints;
    final s = await pc.createAnswer(constraints);
    await pc.setLocalDescription(s);
    _send(ANSWER_EVENT, {
      'description': {'sdp': s.sdp, 'type': s.type}
    });
  }

  void _send(String event, Map<String, dynamic> data) {
    _socket.send(event, data);
  }
}
