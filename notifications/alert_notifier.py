
import os
from datetime import datetime, timezone

import africastalking
from dotenv import load_dotenv

load_dotenv(override=True)


def send_sms(message):
    """Send an SMS through Africa's Talking."""

    enabled = os.getenv("AT_SMS_ENABLED", "false").lower() == "true"

    if not enabled:
        print("Africa's Talking SMS is disabled.")
        return False

    username = os.getenv("AT_USERNAME", "sandbox")
    api_key = os.getenv("AT_API_KEY")
    recipient = os.getenv("AT_RECIPIENT")

    if not api_key or not recipient:
        print("SMS configuration incomplete. Check your .env file.")
        return False

    try:
        africastalking.initialize(username, api_key)

        response = africastalking.SMS.send(
            message,
            [recipient]
        )

        print("\nAFRICA'S TALKING SMS RESPONSE")
        print(response)

        return True

    except Exception as exc:
        print(f"Africa's Talking SMS failed: {exc}")
        return False


def send_temperature_alert(sensor_id, temperature, message):
    """Send console and SMS notifications for temperature alerts."""

    timestamp = datetime.now(timezone.utc).isoformat()

    print("\n" + "=" * 65)
    print("SAVANNA FRESH - TEMPERATURE ALERT")
    print("=" * 65)
    print(f"Timestamp:   {timestamp}")
    print(f"Sensor:      {sensor_id}")
    print(f"Temperature: {temperature} °C")
    print(f"Message:     {message}")
    print("=" * 65)

    sms_message = (
        f"SAVANNA FRESH ALERT: {sensor_id} temperature is "
        f"{temperature} C. Temperature has remained above "
        f"the {os.getenv('TEMPERATURE_THRESHOLD', '8.0')} C threshold "
        f"for approximately 5 minutes. Please investigate."
    )

    if send_sms(sms_message):
        print("SMS notification submitted successfully.")
    else:
        print("SMS unavailable. Console notification remains active.")
