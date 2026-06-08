import os
import json
import time
import smtplib
import threading
from email.message import EmailMessage
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests

SLOW_THRESHOLD_MS = 500
CONNECTION_TIMEOUT_SECONDS = 5
MAX_RETRY_ATTEMPTS = 2

failed_services_pool = []
pool_lock = threading.Lock()


def load_servers():
    environment_variable = os.environ.get("SERVERS")
    if environment_variable:
        url_list = [url.strip() for url in environment_variable.split(",") if url.strip()]
        print(f"Loaded {len(url_list)} servers from environment variable.")
        return url_list

    config_filename = "config.json"
    if os.path.exists(config_filename):
        with open(config_filename, "r", encoding="utf-8") as file:
            config_data = json.load(file)
        url_list = config_data.get("servers", [])
        print(f"Loaded {len(url_list)} servers")
        return url_list

    raise FileNotFoundError("Configuration missing. Please set the SERVERS environment variable or create a config.json file.")


def check_server(url):
    failure_reason = None

    for attempt in range(1, MAX_RETRY_ATTEMPTS + 1):
        try:
            start_time = time.monotonic()
            response = requests.get(url, timeout=CONNECTION_TIMEOUT_SECONDS)
            elapsed_time_ms = (time.monotonic() - start_time) * 1000

            is_healthy = 200 <= response.status_code < 300

            has_valid_json_status = False
            if is_healthy:
                try:
                    json_payload = response.json()
                    if isinstance(json_payload, dict) and json_payload.get("status") == "ok":
                        has_valid_json_status = True
                except (ValueError, TypeError):
                    pass

            is_slow = elapsed_time_ms > SLOW_THRESHOLD_MS

            return {
                "url": url,
                "status_code": response.status_code,
                "response_ms": round(elapsed_time_ms),
                "healthy": is_healthy,
                "slow": is_slow,
                "json_ok": has_valid_json_status,
                "error": None
            }

        except requests.Timeout:
            failure_reason = "TIMEOUT"
        except requests.RequestException:
            failure_reason = "DOWN"

        if attempt < MAX_RETRY_ATTEMPTS:
            time.sleep(0.2)

    return {
        "url": url,
        "status_code": None,
        "response_ms": None,
        "healthy": False,
        "slow": False,
        "json_ok": False,
        "error": failure_reason
    }


def format_result(result):
    url = result["url"]
    error_type = result["error"]

    if error_type == "TIMEOUT":
        return f"{url:<35} — TIMEOUT"
    
    if error_type == "DOWN" or not result["healthy"]:
        code = result["status_code"] if result["status_code"] else "500"
        return f"{url:<35} — DOWN ({code})"

    code = result["status_code"]
    ms = result["response_ms"]
    
    output_line = f"{url:<35} — OK ({code})    — {ms}ms"
    if result["slow"]:
        output_line += "  [slow]"
        
    return output_line


def send_alert(failed_list):
    sender_email = os.environ.get("ALERT_FROM")
    recipient_email = os.environ.get("ALERT_TO")

    if not sender_email or not recipient_email:
        print("\n[Alert] Email alerts skipped — set ALERT_FROM and ALERT_TO environment variables to enable.")
        return

    smtp_host = os.environ.get("ALERT_SMTP", "localhost")
    smtp_port = int(os.environ.get("ALERT_PORT", 587))
    smtp_username = os.environ.get("ALERT_USER")
    smtp_password = os.environ.get("ALERT_PASS")

    email_body = "The Server Health Checker discovered service failures:\n\n"
    email_body += "\n".join(f"  * {url}" for url in failed_list)
    email_body += "\n\nPlease review immediately."

    message = EmailMessage()
    message["Subject"] = f"[Alert] {len(failed_list)} Production Outage Detected"
    message["From"] = sender_email
    message["To"] = recipient_email
    message.set_content(email_body)

    try:
        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.ehlo()
            server.starttls()
            if smtp_username and smtp_password:
                server.login(smtp_username, smtp_password)
            server.send_message(message)
        print(f"\n[Alert] Outage notification dispatched to {recipient_email}.")
    except Exception as network_error:
        print(f"\n[Alert] Failed to route alert notification email: {network_error}")


def main():
    global failed_services_pool
    
    servers_to_test = load_servers()
    print()

    analysis_results = []
    with ThreadPoolExecutor(max_workers=5) as executor:
        future_tasks = {executor.submit(check_server, url): url for url in servers_to_test}
        for completed_task in as_completed(future_tasks):
            single_result = completed_task.result()
            analysis_results.append(single_result)

    analysis_results.sort(key=lambda r: r["url"])

    for record in analysis_results:
        print(format_result(record))
        
        if not record["healthy"]:
            with pool_lock:
                failed_services_pool.append(record["url"])

    print()
    if failed_services_pool:
        clean_failures_string = ", ".join(failed_services_pool)
        print(f"Failed services: {clean_failures_string}")
        send_alert(failed_services_pool)
    else:
        print("All services are healthy.")


if __name__ == "__main__":
    main()