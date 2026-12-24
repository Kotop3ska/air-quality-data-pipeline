import logging

logger = logging.getLogger(__name__)


def check_kafka_message(message):
    value = message.value()

    if value:
        logger.info(
            "Kafka signal received: partition=%s, offset=%s",
            message.partition(),
            message.offset(),
        )
        return True

    return False


def process_consumed_batch(message):
    raw_value = message.value()

    payload = raw_value.decode("utf-8", errors="replace")

    logger.info(
        "[Consumed] offset=%s | payload_preview=%s",
        message.offset(),
        payload[:120],
    )
