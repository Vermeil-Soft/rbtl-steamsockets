use std::{collections::VecDeque, time::{Duration, Instant}};

use crate::{
    common::{SeqId, is_seq_id_past}, error::Error, raw_msg
};

use rbtl_core::{Status, Event};

use hashbrown::HashSet;
use steamworks::{
    Client as SteamClient,
    networking_sockets::{ListenSocket, NetConnection, NetworkingSockets},
    networking_types::{
        NetworkingConfigEntry, NetworkingConfigValue, NetworkingIdentity, NetworkingMessage, NetConnectionEvent,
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

pub struct Socket {
    pub (crate) net_conn: NetConnection,
    // temporary buffer reused to avoid reallocation
    tmp_buff: Vec<u8>,
    /// used to ask steam about the connection, e.g. the ping
    sockets: NetworkingSockets,

    events: VecDeque<SocketEvent>,
    status: SocketStatus,
    remote_identity: NetworkingIdentity,
    config: SocketConfig,

    // seq ids that we have received from remote, and need to be acknowledged 
    received_seq_ids: VecDeque<SeqId>,

    next_seq_id: SeqId,
    // seq_ids where we are waiting for a confirmation. only used for `is_seq_id_received`
    waiting_acks: HashSet<SeqId>,
}

impl std::fmt::Debug for Socket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Socket")
            .field("status", &self.status)
            .field("remote_identity", &self.remote_identity)
            .field("config", &self.config)
            .field("received_seq_ids", &self.received_seq_ids)
            .field("next_seq_id", &self.next_seq_id)
            .field("waiting_acks", &self.waiting_acks)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub struct SendOptions {
    pub reliable: bool,
}

impl SendOptions {
    pub fn new() -> Self {
        Self { reliable: true }
    }
}

impl Default for SendOptions {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone)]
pub struct SocketConfig {
    pub timeout: Option<Duration>,
}

impl SocketConfig {
    pub fn new() -> Self {
        Self { timeout: None }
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
        Self {
            net_conn,
            sockets,
            tmp_buff: Vec::new(),
            received_seq_ids: Default::default(),
            events: Default::default(),
            remote_identity,
            config,
            status: SocketStatus::Connecting,
            next_seq_id: 0,
            waiting_acks: HashSet::new(),
        }
    }

    /// Like `from_net_conn`, but instantly started in the connected state
    pub (crate) fn from_listener(net_conn: NetConnection, sockets: NetworkingSockets, remote_identity: NetworkingIdentity) -> Self {
        let mut r = Self::from_net_conn(net_conn, sockets, remote_identity, Default::default());
        r.update_status(SocketStatus::Connected);
        r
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
        self.net_conn.run_callbacks();
        self.process_incoming_messages();
        self.process_status_change();
    }

    pub fn post_process(&mut self) {
        if !self.status.can_use_net_conn() {
            return
        }
        self.send_acks();
    }

    pub (crate) fn process_incoming_messages(&mut self) {
        self.net_conn.receive_messages_with(|networking_message| {
            let msg_flags = networking_message.send_flags();

            let Some(raw_msg_in) = raw_msg::RawMsgIn::decode_from(&mut self.tmp_buff, networking_message.data()) else {
                log::warn!("could not parse rbtl-steamworks msg {:?} from {:?}",
                    networking_message.message_number(),
                    networking_message.identity_peer()
                );
                return;
            };
            for ack_seq_id in raw_msg_in.common.acks() {
                self.waiting_acks.remove(ack_seq_id);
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
        while let Some(event) = self.net_conn.try_receive_event() {
            self.update_status(SocketStatus::from_networking_conn_state(&event.new_state));
        }
    }

    pub fn raw(&self) -> &NetConnection {
        &self.net_conn
    }

    pub fn raw_mut(&mut self) -> &mut NetConnection {
        &mut self.net_conn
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
        let (info, _lanes) = self.sockets.get_realtime_connection_status(&self.net_conn, 0).ok()?;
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

    fn get_seq_id(&mut self) -> SeqId {
        let seq_id = self.next_seq_id;
        self.next_seq_id = self.next_seq_id.wrapping_add(1);
        seq_id
    }

    pub fn send_data(&mut self, data: &[u8], send_options: SendOptions) -> Result<SeqId, Error> {
        if !self.status.can_use_net_conn() {
            return Err(Error::new("failed to send p2p steamworks sockets msg: disconnected"));
        }
        if data.is_empty() {
            // a message without data has no seq_id on the wire (see raw_msg), so it could never be acknowledged
            return Err(Error::new("failed to send p2p steamworks sockets msg: empty messages can't be sent"));
        }
        let seq_id = self.get_seq_id();
        let send_flags = if send_options.reliable {
            SendFlags::RELIABLE_NO_NAGLE
        } else {
            SendFlags::UNRELIABLE_NO_NAGLE
        };

        let raw_msg_out = raw_msg::RawMsgOut::new(&mut self.received_seq_ids, seq_id, data);
        raw_msg_out.encode_into(&mut self.tmp_buff);
        if let Err(e) = self.net_conn.send_message(&self.tmp_buff, send_flags) {
            Self::requeue_acks(&mut self.received_seq_ids, &raw_msg_out);
            return Err(Error::from_cause("failed to send p2p steamworks sockets msg", e));
        }
        if send_options.reliable {
            self.waiting_acks.insert(seq_id);
        }

        Ok(seq_id)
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
        // a message holds a limited number of acks: send as many as needed, so they never pile up
        while !self.received_seq_ids.is_empty() {
            // a message without data doesn't carry its seq_id (see raw_msg), so don't use up one
            let raw_msg_out = raw_msg::RawMsgOut::new(&mut self.received_seq_ids, 0, &[]);
            raw_msg_out.encode_into(&mut self.tmp_buff);
            if let Err(e) = self.net_conn.send_message(&self.tmp_buff, SendFlags::RELIABLE_NO_NAGLE) {
                log::warn!("failed to send p2p steamworks ack msg: {}", e);
                Self::requeue_acks(&mut self.received_seq_ids, &raw_msg_out);
                return;
            }
        }
    }

    pub fn remote_identity(&self) -> NetworkingIdentity {
        self.remote_identity.clone()
    }

    pub fn is_seq_id_received(&self, seq_id: SeqId) -> bool {
        let last_sent_seq_id = self.next_seq_id.wrapping_sub(1);
        is_seq_id_past(last_sent_seq_id, seq_id) && !self.waiting_acks.contains(&seq_id)
    }

    pub (crate) fn apply_config(&mut self) -> bool {
        use steamworks::networking_types::{NetworkingConfigEntry, NetworkingConfigValue};
        if !self.status.can_use_net_conn() {
            return false
        }
        if let Some(timeout) = &self.config.timeout {
            let timeout_ms = timeout.as_millis() as i32;
            let ok1 = self.net_conn.set_config_value(NetworkingConfigEntry::new_int32(
                NetworkingConfigValue::TimeoutInitial, timeout_ms
            ));
            let ok2 = self.net_conn.set_config_value(NetworkingConfigEntry::new_int32(
                NetworkingConfigValue::TimeoutConnected, timeout_ms
            ));
            ok1 && ok2
        } else {
            let ok1 = self.net_conn.unset_config_value(NetworkingConfigValue::TimeoutInitial);
            let ok2 = self.net_conn.unset_config_value(NetworkingConfigValue::TimeoutConnected);
            ok1 && ok2
        }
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

    pub fn send_end(&mut self) {
        self.set_terminated(false);
        // self.net_conn.close(NetConnectionEnd::MiscGeneric, None, enable_linger);
        // we can't really do anything here... steamworks's net_conn.close consumes the socket and with good
        // reason: it actually completely frees the underlying socket and makes it unusable
        // so basically this function is useless as-is
    }

    pub fn set_terminated(&mut self, by_remote: bool) {
        self.update_status(SocketStatus::Terminated { by_remote });
    }

    /// Sets the status from the reason steam gives for a disconnection
    pub (crate) fn set_disconnected(&mut self, end_reason: &NetConnectionEnd) {
        self.update_status(SocketStatus::from_end_reason(end_reason));
    }
}