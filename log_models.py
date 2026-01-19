from dataclasses import dataclass, field
from enum import Enum
import time

class ResponseType(Enum):
    REQUEST = "REQUEST"
    ACCEPT = "ACCEPT"
    COMMIT = "COMMIT"
    PREPARE = "PREPARE"
    PREPARED = "PREPARED"
    COMMITTED = "COMMITTED"
    ABORT = "ABORT"
    SUCCESS = "SUCCESS"
    FAILURE = "FAILURE"
    NEWVIEW = "NEWVIEW"

class LogStatus(Enum):
    A = "ACCEPTED"
    C = "COMMITTED"
    E = "EXECUTED"
    X = "NOSTATUS"

class LogType:
    IS = "INTRASHARD"
    P = "PREPARE"
    C = "COMMIT"
    AB = "ABORT"

@dataclass
class Ballot:
    ballotID: int
    nodeID: int

@dataclass
class ClientRequest:
    type: ResponseType
    sender: int
    receiver: int | None
    amount: float | None
    timestamp: float
    clientID: int

@dataclass
class ClientResponse:
    type: ResponseType
    timestamp: float
    clientID: int
    balance: int
    read_only: bool = False
    node_id: int | None = None

@dataclass
class Transaction:
    sender: int
    receiver: int
    amount: float

@dataclass
class PayloadCrossShard:
    type: ResponseType
    t: Transaction
    m: ClientRequest

@dataclass
class PayloadIntraShard:
    type: ResponseType
    ballot: Ballot
    seq: int
    reqType: ResponseType | None
    clientReq: ClientRequest

@dataclass
class LogEntry:
    type: LogType
    status: LogStatus
    ballot: Ballot
    seq: int
    value: ClientRequest | None

@dataclass
class NewViewAcceptLog:
    ballot: Ballot
    seq: int
    value: ClientRequest

@dataclass
class PayloadLeaderElection:
    type: ResponseType
    ballot: Ballot

@dataclass
class PayloadLeaderElectionAck:
    type: ResponseType
    ballot: Ballot
    acplogs: list[NewViewAcceptLog]
    acceptorID: int | None = None
