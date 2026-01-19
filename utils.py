from log_models import ClientRequest, ClientResponse, ResponseType, PayloadIntraShard, PayloadCrossShard, PayloadLeaderElection, PayloadLeaderElectionAck, Transaction, Ballot, NewViewAcceptLog

def client_request_to_dict(client_request):
    """Convert ClientRequest to dictionary"""
    result = {
        'type': client_request.type.value,
        'sender': client_request.sender,
        'timestamp': client_request.timestamp,
        'clientID': client_request.clientID
    }
    if client_request.receiver is not None:
        result['receiver'] = client_request.receiver
    if client_request.amount is not None:
        result['amount'] = client_request.amount
    return result

def dict_to_client_request(request_dict):
    """Convert dictionary to ClientRequest"""
    return ClientRequest(
        type=ResponseType(request_dict.get('type', 'REQUEST')),
        sender=request_dict['sender'],
        receiver=request_dict.get('receiver'),
        amount=request_dict.get('amount'),
        timestamp=request_dict.get('timestamp', 0),
        clientID=request_dict.get('clientID', 0)
    )

def payload_to_dict(payload):
    """Convert PayloadIntraShard to dictionary"""
    result = {
        'type': payload.type.value,
        'ballot': {'ballotID': payload.ballot.ballotID, 'nodeID': payload.ballot.nodeID},
        'seq': payload.seq,
        'clientReq': client_request_to_dict(payload.clientReq),
        'reqType': payload.reqType.value if payload.reqType is not None else 'NONE'
    }
    return result

def dict_to_payload(payload_dict):
    """Convert dictionary to PayloadIntraShard"""
    ballot_dict = payload_dict['ballot']
    ballot = Ballot(ballotID=ballot_dict['ballotID'], nodeID=ballot_dict['nodeID'])
    client_req = dict_to_client_request(payload_dict['clientReq'])
    


    req_type = None
    if 'reqType' in payload_dict:
        req_type_value = payload_dict['reqType']

        if req_type_value is not None and req_type_value != '' and req_type_value != 'NONE':
            try:
                req_type = ResponseType(req_type_value)
            except (ValueError, KeyError):

                req_type = None

    


    try:
        return PayloadIntraShard(
            type=ResponseType(payload_dict['type']),
            ballot=ballot,
            seq=payload_dict['seq'],
            reqType=req_type,
            clientReq=client_req
        )
    except TypeError as e:

        print(f"ERROR in dict_to_payload: {e}")
        print(f"  payload_dict keys: {list(payload_dict.keys())}")
        print(f"  reqType value: {payload_dict.get('reqType', 'MISSING')}")
        print(f"  req_type: {req_type}")
        raise

def payload_cross_shard_to_dict(payload):
    """Convert PayloadCrossShard to dictionary"""
    return {
        'type': payload.type.value,
        't': {
            'sender': payload.t.sender,
            'receiver': payload.t.receiver,
            'amount': payload.t.amount
        },
        'm': client_request_to_dict(payload.m)
    }

def dict_to_payload_cross_shard(payload_dict):
    """Convert dictionary to PayloadCrossShard"""
    transaction = Transaction(
        sender=payload_dict['t']['sender'],
        receiver=payload_dict['t']['receiver'],
        amount=payload_dict['t']['amount']
    )
    client_req = dict_to_client_request(payload_dict['m'])
    return PayloadCrossShard(
        type=ResponseType(payload_dict['type']),
        t=transaction,
        m=client_req
    )

def get_cluster_for_client(client_id, cluster_map):
    """Get the cluster for a given client ID based on the cluster map.
    Supports both range-based mapping (keys are thresholds) and direct mapping (keys are client IDs).
    """

    if client_id in cluster_map:
        return cluster_map[client_id]
    

    for threshold, cluster in sorted(cluster_map.items()):
        if client_id <= threshold:
            return cluster
    return None

def client_response_to_dict(client_response):
    """Convert ClientResponse to dictionary"""
    return {
        'type': client_response.type.value,
        'timestamp': client_response.timestamp,
        'clientID': client_response.clientID,
        'balance': client_response.balance,
        'read_only': client_response.read_only,
        'node_id': client_response.node_id
    }

def dict_to_client_response(response_dict):
    """Convert dictionary to ClientResponse"""
    return ClientResponse(
        type=ResponseType(response_dict.get('type', 'FAILURE')),
        timestamp=response_dict.get('timestamp', 0),
        clientID=response_dict.get('clientID', 0),
        balance=response_dict.get('balance', 0),
        read_only=response_dict.get('read_only', False),
        node_id=response_dict.get('node_id', None)
    )

def payload_leader_election_to_dict(payload: PayloadLeaderElection):
    return {
        "type": payload.type.value if payload.type else None,
        "ballot": {"ballotID": payload.ballot.ballotID, "nodeID": payload.ballot.nodeID} if payload.ballot else {}
    }

def dict_to_payload_leader_election(payload_dict):
    ballot_dict = payload_dict.get("ballot", {})
    ballot = Ballot(
        ballotID=ballot_dict.get("ballotID", 0),
        nodeID=ballot_dict.get("nodeID", 0)
    )
    payload_type = payload_dict.get("type", None)
    payload_type = ResponseType(payload_type) if payload_type else None
    return PayloadLeaderElection(
        type=payload_type,
        ballot=ballot
    )

def payload_leader_election_ack_to_dict(payload):
    return {
        "type": payload.type.value if payload.type else None,
        "ballot": {"ballotID": payload.ballot.ballotID, "nodeID": payload.ballot.nodeID} if payload.ballot else {},
        "acplogs": [
            {
                "ballot": {"ballotID": log.ballot.ballotID, "nodeID": log.ballot.nodeID} if log.ballot else {},
                "seq": log.seq,
                "value": client_request_to_dict(log.value) if log.value else None
            }
            for log in payload.acplogs
        ],
        "acceptorID": payload.acceptorID
    }

def dict_to_payload_leader_election_ack(payload_dict):
    ballot_dict = payload_dict.get("ballot", {})
    ballot = Ballot(
        ballotID=ballot_dict.get("ballotID", 0),
        nodeID=ballot_dict.get("nodeID", 0)
    )
    acplogs = []
    for log_dict in payload_dict.get("acplogs", []):
        log_ballot_dict = log_dict.get("ballot", {})
        log_ballot = Ballot(
            ballotID=log_ballot_dict.get("ballotID", 0),
            nodeID=log_ballot_dict.get("nodeID", 0)
        )
        client_req = dict_to_client_request(log_dict["value"]) if log_dict.get("value") else None
        acplogs.append(NewViewAcceptLog(ballot=log_ballot, seq=log_dict.get("seq", 0), value=client_req))
    payload_type = payload_dict.get("type", None)
    payload_type = ResponseType(payload_type) if payload_type else None
    return PayloadLeaderElectionAck(
        type=payload_type,
        ballot=ballot,
        acplogs=acplogs,
        acceptorID=payload_dict.get("acceptorID", None)
    )
