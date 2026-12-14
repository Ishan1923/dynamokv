class NodeDown(Exception):
    pass


class QuorumNotReached(Exception):
    pass


class WriteQuorumNotReached(QuorumNotReached):
    """Some replicas may already expose this write. A retry is a new write."""

    def __init__(self, key, acknowledgments, required):
        super().__init__(f"put({key}): {acknowledgments} acks < W={required}")
        self.acknowledgments = acknowledgments
        self.required = required
