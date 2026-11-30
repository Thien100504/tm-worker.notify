"""How a sender reports that a notification did not go out."""


class DeliveryError(Exception):
    """The notification was not delivered.

    permanent=False: worth trying again later (network, server busy, DB down).
    permanent=True: trying again will not help (bad credentials, unknown chat,
    rejected address); the message goes straight to the dead-letter queue.
    """

    def __init__(self, reason: str, permanent: bool = False):
        super().__init__(reason)
        self.permanent = permanent
