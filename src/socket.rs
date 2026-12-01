use std::{collections::VecDeque, time::{Duration, Instant}};

use crate::{
    common::SeqId, error::Error, raw_msg
};

use rbtl_core::{Status, Event};

use steamworks::{
    Client as SteamClient, SteamError,
    networking_sockets::{NetConnection, NetworkingSockets},
    networking_types::{
        AppNetConnectionEnd, NetworkingConfigEntry, NetworkingConfigValue, NetworkingIdentity,
        NetConnectionEnd, SendFlags, NetworkingConnectionState
    }
};

/// Represents the internal connection status of the Socket.
#[derive(Debug, Clone, PartialEq)]
pub enum SocketStatus {
    Connecting,
    /// Unfortunately steam doesn't allow us to make the distinction between timeout and an actual network error
    /// so they're both under this status
    LocalError,
    Connected,

    Terminated { by_remote: bool },
}

impl SocketStatus {
    pub fn to_rbtl_status(self) -> Status {
        match self {
            SocketStatus::Connected => Status::Ok,
            SocketStatus::Connecting => Status::Connecting,
            SocketStatus::LocalError => Status::Timeout,
            SocketStatus::Terminated { by_remote } => Status::Ended { by_remote },
        }
    }

    pub fn from_networking_conn_state(net_conn_state: &NetworkingConnectionState) -> Self {
        match net_conn_state {
            NetworkingConnectionState::ClosedByPeer => Self::Terminated { by_remote: true },
            NetworkingConnectionState::Connected => Self::Connected,
            NetworkingConnectionState::FindingRoute => Self::Connecting,
            NetworkingConnectionState::Connecting => Self::Connecting,
            NetworkingConnectionState::None => Self::LocalError,
            NetworkingConnectionState::ProblemDetectedLocally => Self::LocalError
        }
    }

    /// Status after a disconnection, from the reason steam gives
    pub fn from_end_reason(end_reason: &NetConnectionEnd) -> Self {
        match end_reason {
            // the remote application closed the connection
            NetConnectionEnd::App(_) => Self::Terminated { by_remote: true },
            // anything else is a problem with the network, steam, or the remote not answering
            _ => Self::LocalError,
        }
    }

    pub fn can_use_net_conn(&self) -> bool {
        matches!(self, Self::Connecting | Self::Connected)
    }

    pub fn is_connected(&self) -> bool {
        matches!(self, Self::Connected)
    }
}

#[derive(Debug)]
pub enum SocketEvent {
    Data(Box<[u8]>),
    StatusChanged(SocketStatus),
}

impl SocketEvent {
    pub fn to_rbtl_event(self) -> Event {
        match self {
            Self::Data(d) => Event::Data(d),
            Self::StatusChanged(s) => Event::StatusChanged(s.to_rbtl_status())
        }
    }
}

/// What we know about a message we sent, see `SentMessages`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SentMessage {
    /// sent unreliable: the remote never acknowledges it, so we can't know if it was received
    Unreliable,
    WaitingAck,
    Acked,
}

/// What we know about the last `SentMessages::LEN` messages we sent, to answer `is_seq_id_received`.
///
/// Older messages are forgotten, so the memory is bounded even if the remote stops acknowledging.
#[derive(Debug, Default)]
struct SentMessages {
    /// the last element is the message with seq_id `next_seq_id - 1`, the one before `next_seq_id - 2`, ...
    messages: VecDeque<SentMessage>,
    next_seq_id: SeqId,
}

impl SentMessages {
    const LEN: usize = 1024;

    /// The seq_id the next sent message will have
    fn next_seq_id(&self) -> SeqId {
        self.next_seq_id
    }

    /// Records that the message with seq_id `next_seq_id()` was sent
    fn push(&mut self, sent: SentMessage) {
        if self.messages.len() == Self::LEN {
            self.messages.pop_front();
        }
        self.messages.push_back(sent);
        self.next_seq_id = self.next_seq_id.wrapping_add(1);
    }

    fn index(&self, seq_id: SeqId) -> Option<usize> {
        // 0 for the last sent message; ids "in the future" wrap to a huge age, which is never in the window
        let age = self.next_seq_id.wrapping_sub(1).wrapping_sub(seq_id) as usize;
        if age < self.messages.len() {
            Some(self.messages.len() - 1 - age)
        } else {
            None
        }
    }

    fn get(&self, seq_id: SeqId) -> Option<SentMessage> {
        self.index(seq_id).map(|i| self.messages[i])
    }

    /// The remote acknowledged `seq_id`. Acks for messages we don't know (or not reliable) are ignored.
    fn ack(&mut self, seq_id: SeqId) {
        if let Some(i) = self.index(seq_id) {
            if self.messages[i] == SentMessage::WaitingAck {
                self.messages[i] = SentMessage::Acked;
            }
        }
    }
}

pub struct Socket {
    /// None once we have closed the connection ourselves (steam's close consumes it)
    pub (crate) net_conn: Option<NetConnection>,
    // temporary buffer for decoding received messages, reused to avoid reallocation
    tmp_buff: Vec<u8>,
    /// used to ask steam about the connection, e.g. the ping
    sockets: NetworkingSockets,

    events: VecDeque<SocketEvent>,
    status: SocketStatus,
    remote_identity: NetworkingIdentity,
    config: SocketConfig,

    // seq ids that we have received from remote, and need to be acknowledged
    received_seq_ids: VecDeque<SeqId>,

    sent_messages: SentMessages,
}

impl std::fmt::Debug for Socket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Socket")
            .field("status", &self.status)
            .field("remote_identity", &self.remote_identity)
            .field("config", &self.config)
            .field("received_seq_ids", &self.received_seq_ids)
            .field("next_seq_id", &self.sent_messages.next_seq_id())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub struct SendOptions {
    pub reliable: bool,
    /// Index of the lane to send on, see `SocketConfig::lanes`. 0 (the default) always exists.
    pub lane: u16,
}

impl SendOptions {
    pub fn new() -> Self {
        Self { reliable: true, lane: 0 }
    }

    pub fn with_lane(mut self, lane: u16) -> Self {
        self.lane = lane;
        self
    }
}

impl Default for SendOptions {
    fn default() -> Self {
        Self::new()
    }
}

/// An outbound message stream, see `NetworkingSockets::configure_connection_lanes`.
///
/// Reliable messages are only ordered with the other messages of their lane, so a late message on a lane
/// doesn't block the others.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LaneConfig {
    /// Lower values are sent first: a lane is only sent on when all the lanes with a lower value are empty.
    pub priority: i32,
    /// Proportion of the bandwidth this lane gets, relative to the other lanes of the same priority. Must be > 0.
    pub weight: u16,
}

impl LaneConfig {
    pub fn new(priority: i32, weight: u16) -> Self {
        Self { priority, weight }
    }
}

#[derive(Debug, Clone)]
pub struct SocketConfig {
    pub timeout: Option<Duration>,
    /// The lanes we send on: `SendOptions::lane` is an index in this list.
    ///
    /// Empty means a single lane, the default. Each side configures its own lanes, the receiver doesn't need to.
    /// Lanes can be added later with `set_config`, but never removed.
    pub lanes: Vec<LaneConfig>,
}

impl SocketConfig {
    pub fn new() -> Self {
        Self { timeout: None, lanes: Vec::new() }
    }

    pub fn with_lanes(mut self, lanes: Vec<LaneConfig>) -> Self {
        self.lanes = lanes;
        self
    }
}

impl Default for SocketConfig {
    fn default() -> Self {
        Self::new()
    }
}

pub struct SocketCreateParams {
    pub remote_identity: NetworkingIdentity,
    pub virt_port: i32
}

impl SocketCreateParams {
    pub fn new<I: Into<NetworkingIdentity>>(identity: I) -> Self {
        Self {
            remote_identity: identity.into(),
            virt_port: 0
        }
    }

    pub fn with_virt_port(mut self, virt_port: i32) -> Self {
        self.virt_port = virt_port;
        self
    }
}

impl Socket {
    pub fn get_networking_options(timeout: Option<Duration>) -> Vec<NetworkingConfigEntry> {
        let mut options = vec![];
        if let Some(timeout) = timeout {
            let timeout_ms = timeout.as_millis() as i32;
            options.push(NetworkingConfigEntry::new_int32(NetworkingConfigValue::TimeoutConnected, timeout_ms));
            options.push(NetworkingConfigEntry::new_int32(NetworkingConfigValue::TimeoutInitial, timeout_ms));
        }
        options
    }

    pub (crate) fn from_net_conn(net_conn: NetConnection, sockets: NetworkingSockets, remote_identity: NetworkingIdentity, config: SocketConfig) -> Self {
        Self::configure_lanes(&sockets, &net_conn, &config.lanes);
        Self {
            net_conn: Some(net_conn),
            sockets,
            tmp_buff: Vec::new(),
            received_seq_ids: Default::default(),
            events: Default::default(),
            remote_identity,
            config,
            status: SocketStatus::Connecting,
            sent_messages: Default::default(),
        }
    }

    /// Like `from_net_conn`, but instantly started in the connected state
    pub (crate) fn from_listener(net_conn: NetConnection, sockets: NetworkingSockets, remote_identity: NetworkingIdentity, config: SocketConfig) -> Self {
        let mut r = Self::from_net_conn(net_conn, sockets, remote_identity, config);
        r.update_status(SocketStatus::Connected);
        r
    }

    /// Steam can be told about the lanes before the connection is established.
    fn configure_lanes(sockets: &NetworkingSockets, net_conn: &NetConnection, lanes: &[LaneConfig]) -> bool {
        if lanes.is_empty() {
            return true
        }
        let priorities: Vec<i32> = lanes.iter().map(|l| l.priority).collect();
        let weights: Vec<u16> = lanes.iter().map(|l| l.weight).collect();
        if let Err(e) = sockets.configure_connection_lanes(net_conn, lanes.len() as i32, &priorities, &weights) {
            log::error!("failed to configure {} steamworks sockets lanes: {}", lanes.len(), e);
            return false
        }
        true
    }

    pub fn new(steam: &SteamClient, create_params: SocketCreateParams) -> Result<Self, Error> {
        Self::new_with(steam, create_params, Default::default())
    }

    pub fn new_with(steam: &SteamClient, params: SocketCreateParams, config: SocketConfig) -> Result<Self, Error> {
        let net_options = Self::get_networking_options(config.timeout);
        log::info!("trying to connect to id {:?}", params.remote_identity);
        let sockets = steam.networking_sockets();
        let net_conn = sockets
            .connect_p2p(params.remote_identity.clone(), params.virt_port, net_options)
            .map_err(|e| Error::from_cause("failed to create steamworks-networkingsockets handle", e))?;

        Ok(Self::from_net_conn(net_conn, sockets, params.remote_identity, config))
    }

    /// Processes this socket's internals.
    ///
    /// Warning: must not be called if coming from a `Listener`. Nothing is going to happen if you do that,
    /// but the calls will be made twice.
    pub fn process(&mut self) {
        if !self.status.can_use_net_conn() {
            return
        }
        self.process_from_listener();
        self.process_status_change();
    }

    /// What the listener does for each of its remotes: status changes are received by the listener itself.
    pub (crate) fn process_from_listener(&mut self) {
        let Some(net_conn) = &self.net_conn else { return };
        net_conn.run_callbacks();
        self.process_incoming_messages();
    }

    pub fn post_process(&mut self) {
        if !self.status.can_use_net_conn() {
            return
        }
        self.send_acks();
    }

    fn process_incoming_messages(&mut self) {
        let Some(net_conn) = &mut self.net_conn else { return };
        net_conn.receive_messages_with(|networking_message| {
            let msg_flags = networking_message.send_flags();

            let Some(raw_msg_in) = raw_msg::RawMsgIn::decode_from(&mut self.tmp_buff, networking_message.data()) else {
                log::warn!("could not parse rbtl-steamworks msg {:?} from {:?}",
                    networking_message.message_number(),
                    networking_message.identity_peer()
                );
                return;
            };
            for ack_seq_id in raw_msg_in.common.acks() {
                self.sent_messages.ack(*ack_seq_id);
            }
            // only messages with data have a seq_id to acknowledge: ack-only messages are reliable too, but acking
            // them would make both sides send acks of acks back and forth forever
            if raw_msg_in.common.has_data && msg_flags.contains(SendFlags::RELIABLE) {
                self.received_seq_ids.push_back(raw_msg_in.common.seq_id);
            }
            if raw_msg_in.common.has_data {
                self.events.push_back(SocketEvent::Data(self.tmp_buff.clone().into_boxed_slice()));
            }
        })
    }

    fn update_status(&mut self, new_status: SocketStatus) {
        if new_status != self.status {
            self.status = new_status;
            self.events.push_back(SocketEvent::StatusChanged(self.status.clone()));
        }
    }

    fn process_status_change(&mut self) {
        while let Some(event) = self.net_conn.as_ref().and_then(|net_conn| net_conn.try_receive_event()) {
            self.update_status(SocketStatus::from_networking_conn_state(&event.new_state));
        }
    }

    /// The steam connection, None once we have ended it (see `send_end`)
    pub fn raw(&self) -> Option<&NetConnection> {
        self.net_conn.as_ref()
    }

    /// The steam connection, None once we have ended it (see `send_end`)
    pub fn raw_mut(&mut self) -> Option<&mut NetConnection> {
        self.net_conn.as_mut()
    }

    pub fn status(&self) -> SocketStatus {
        self.status.clone()
    }

    pub fn drain_events(&mut self) -> impl Iterator<Item=SocketEvent> {
        self.events.drain(..)
    }

    pub fn next_event(&mut self) -> Option<SocketEvent> {
        self.events.pop_front()
    }

    /// Returns the ping to the remote in ms, as measured by steam.
    ///
    /// Returns None if we are not connected, or if steam doesn't know it yet.
    pub fn steam_ping(&self) -> Option<u32> {
        if !self.status.is_connected() {
            return None;
        }
        let net_conn = self.net_conn.as_ref()?;
        let (info, _lanes) = self.sockets.get_realtime_connection_status(net_conn, 0).ok()?;
        // negative when unknown
        u32::try_from(info.ping()).ok()
    }

    /// Returns the ping to the remote in ms, as measured by steam.
    ///
    /// Steam's ping is already smoothed over time, so `seconds` is ignored: it is only here to match the other
    /// implementations.
    pub fn avg_ping(&self, _seconds: f32) -> Option<f32> {
        self.steam_ping().map(|ping| ping as f32)
    }

    /// Returns the ping in ms as measured by steam, and when it was read (always now).
    pub fn last_ping_info(&self) -> Option<(u32, Instant)> {
        self.steam_ping().map(|ping| (ping, Instant::now()))
    }

    pub fn send_data(&mut self, data: &[u8], send_options: SendOptions) -> Result<SeqId, Error> {
        let Some(net_conn) = self.net_conn.as_ref().filter(|_| self.status.can_use_net_conn()) else {
            return Err(Error::new("failed to send p2p steamworks sockets msg: disconnected"));
        };
        if data.is_empty() {
            // a message without data has no seq_id on the wire (see raw_msg), so it could never be acknowledged
            return Err(Error::new("failed to send p2p steamworks sockets msg: empty messages can't be sent"));
        }
        let seq_id = self.sent_messages.next_seq_id();
        let send_flags = if send_options.reliable {
            SendFlags::RELIABLE_NO_NAGLE
        } else {
            SendFlags::UNRELIABLE_NO_NAGLE
        };

        // acks only go with reliable messages: if an unreliable one is lost, its acks would be lost with it.
        // They are sent with the next reliable message, or by `send_acks`.
        let mut no_acks = VecDeque::new();
        let acks = if send_options.reliable { &mut self.received_seq_ids } else { &mut no_acks };
        let raw_msg_out = raw_msg::RawMsgOut::new(acks, seq_id, data);
        if let Err(e) = Self::send_raw(&self.sockets, net_conn, &raw_msg_out, send_flags, send_options.lane) {
            Self::requeue_acks(&mut self.received_seq_ids, &raw_msg_out);
            return Err(Error::from_cause("failed to send p2p steamworks sockets msg", e));
        }
        // the seq_id is only used up once the message is really sent
        self.sent_messages.push(if send_options.reliable { SentMessage::WaitingAck } else { SentMessage::Unreliable });

        Ok(seq_id)
    }

    /// Encodes the message directly in a buffer allocated by steam, which then takes ownership of it.
    ///
    /// `NetConnection::send_message` would copy the encoded bytes, and only sends on lane 0.
    fn send_raw(sockets: &NetworkingSockets, net_conn: &NetConnection, raw_msg_out: &raw_msg::RawMsgOut, send_flags: SendFlags, lane: u16) -> Result<(), SteamError> {
        let mut message = sockets.networking_utils().allocate_message(raw_msg_out.encoded_len());
        raw_msg_out.encode_to(message.data_mut());
        message.set_connection(net_conn);
        message.set_send_flags(send_flags);
        message.set_lane(lane);
        sockets.send_messages([message]).pop().expect("one result per message sent").map(|_| ())
    }

    /// Puts back the acks of a message that could not be sent, so they are sent with the next one
    fn requeue_acks(received_seq_ids: &mut VecDeque<SeqId>, raw_msg_out: &raw_msg::RawMsgOut) {
        for ack_seq_id in raw_msg_out.common.acks().iter().rev() {
            received_seq_ids.push_front(*ack_seq_id);
        }
    }

    /// Send non-sent acks if there are any to send.
    ///
    /// They are usually sent at the same time as messages, but sometimes we don't have messages
    /// to send, so this must be called manually just in case.
    ///
    /// Automatically called by `post_processing`
    pub fn send_acks(&mut self) {
        let Some(net_conn) = &self.net_conn else { return };
        // a message holds a limited number of acks: send as many as needed, so they never pile up
        while !self.received_seq_ids.is_empty() {
            // a message without data doesn't carry its seq_id (see raw_msg), so don't use up one
            let raw_msg_out = raw_msg::RawMsgOut::new(&mut self.received_seq_ids, 0, &[]);
            if let Err(e) = Self::send_raw(&self.sockets, net_conn, &raw_msg_out, SendFlags::RELIABLE_NO_NAGLE, 0) {
                log::warn!("failed to send p2p steamworks ack msg: {}", e);
                Self::requeue_acks(&mut self.received_seq_ids, &raw_msg_out);
                return;
            }
        }
    }

    pub fn remote_identity(&self) -> NetworkingIdentity {
        self.remote_identity.clone()
    }

    /// Returns whether or not a sent message has been received by the remote.
    ///
    /// Ok(true) = has been received
    /// Ok(false) = has not been received yet
    /// Err(()) = sent unreliable (we can't know), invalid seq_id, or sent too long ago (more than 1024 messages ago)
    pub fn is_seq_id_received(&self, seq_id: SeqId) -> Result<bool, ()> {
        match self.sent_messages.get(seq_id) {
            Some(SentMessage::Acked) => Ok(true),
            Some(SentMessage::WaitingAck) => Ok(false),
            Some(SentMessage::Unreliable) | None => Err(()),
        }
    }

    pub (crate) fn apply_config(&mut self) -> bool {
        use steamworks::networking_types::{NetworkingConfigEntry, NetworkingConfigValue};
        if !self.status.can_use_net_conn() {
            return false
        }
        let Some(net_conn) = &self.net_conn else { return false };
        let ok_lanes = Self::configure_lanes(&self.sockets, net_conn, &self.config.lanes);
        let ok_timeout = if let Some(timeout) = &self.config.timeout {
            let timeout_ms = timeout.as_millis() as i32;
            let ok1 = net_conn.set_config_value(NetworkingConfigEntry::new_int32(
                NetworkingConfigValue::TimeoutInitial, timeout_ms
            ));
            let ok2 = net_conn.set_config_value(NetworkingConfigEntry::new_int32(
                NetworkingConfigValue::TimeoutConnected, timeout_ms
            ));
            ok1 && ok2
        } else {
            let ok1 = net_conn.unset_config_value(NetworkingConfigValue::TimeoutInitial);
            let ok2 = net_conn.unset_config_value(NetworkingConfigValue::TimeoutConnected);
            ok1 && ok2
        };
        ok_lanes && ok_timeout
    }

    pub fn set_config(&mut self, config: SocketConfig) -> bool {
        self.config = config;
        self.apply_config()
    }

    pub fn get_config(&self) -> SocketConfig {
        self.config.clone()
    }

    // Only returns true if the connection is disconnected and we don't have any more events to analyze
    pub fn should_clear(&self) -> bool {
        !self.status.can_use_net_conn() && self.events.is_empty()
    }

    /// Ends the connection: the remote is told, after steam has sent everything still queued.
    ///
    /// The socket can't send nor receive anything after this, but its events can still be read.
    pub fn send_end(&mut self) {
        self.close_net_conn();
        self.set_terminated(false);
    }

    /// Closes the steam connection, if not already done.
    ///
    /// "linger" lets steam keep sending the reliable messages still queued before really closing,
    /// so the last messages are not lost.
    fn close_net_conn(&mut self) {
        if let Some(net_conn) = self.net_conn.take() {
            net_conn.close(NetConnectionEnd::App(AppNetConnectionEnd::generic_normal()), Some("ended"), true);
        }
    }

    pub fn set_terminated(&mut self, by_remote: bool) {
        self.update_status(SocketStatus::Terminated { by_remote });
    }

    /// Sets the status from the reason steam gives for a disconnection
    pub (crate) fn set_disconnected(&mut self, end_reason: &NetConnectionEnd) {
        self.update_status(SocketStatus::from_end_reason(end_reason));
    }
}

impl Drop for Socket {
    /// Without this, dropping the `NetConnection` closes it without linger: queued messages would be lost
    fn drop(&mut self) {
        self.close_net_conn();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sent_messages_window() {
        let mut sent = SentMessages::default();
        assert_eq!(sent.get(0), None);
        sent.push(SentMessage::WaitingAck); // 0
        sent.push(SentMessage::Unreliable); // 1
        sent.push(SentMessage::WaitingAck); // 2
        assert_eq!(sent.get(0), Some(SentMessage::WaitingAck));
        assert_eq!(sent.get(1), Some(SentMessage::Unreliable));
        // not sent yet
        assert_eq!(sent.get(3), None);
        assert_eq!(sent.get(u32::MAX), None);

        sent.ack(2);
        sent.ack(1); // unreliable: stays unknown
        sent.ack(500); // never sent: ignored
        assert_eq!(sent.get(2), Some(SentMessage::Acked));
        assert_eq!(sent.get(1), Some(SentMessage::Unreliable));
        assert_eq!(sent.get(0), Some(SentMessage::WaitingAck));

        // old messages are forgotten, the memory stays bounded
        for _ in 0..SentMessages::LEN {
            sent.push(SentMessage::WaitingAck);
        }
        assert_eq!(sent.messages.len(), SentMessages::LEN);
        assert_eq!(sent.get(2), None);
        assert_eq!(sent.get(3), Some(SentMessage::WaitingAck));
    }

    #[test]
    fn sent_messages_wrapping_seq_id() {
        let mut sent = SentMessages { messages: VecDeque::new(), next_seq_id: u32::MAX };
        sent.push(SentMessage::WaitingAck); // u32::MAX
        sent.push(SentMessage::WaitingAck); // 0
        sent.ack(u32::MAX);
        assert_eq!(sent.get(u32::MAX), Some(SentMessage::Acked));
        assert_eq!(sent.get(0), Some(SentMessage::WaitingAck));
        assert_eq!(sent.next_seq_id(), 1);
    }
}
