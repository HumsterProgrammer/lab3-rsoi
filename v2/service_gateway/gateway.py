import os
import math
import threading
import queue
import time
import uuid
from datetime import date
import requests
from flask import Flask, request, jsonify

app = Flask(__name__)

RESERVATION_URL = os.environ.get("RESERVATION_URL", "http://localhost:8070")
PAYMENT_URL = os.environ.get("PAYMENT_URL", "http://localhost:8060")
LOYALTY_URL = os.environ.get("LOYALTY_URL", "http://localhost:8050")

FALLBACK_LOYALTY = {"status": "BRONZE", "discount": 5, "reservationCount": 0}


# ==================== Circuit Breaker ====================
class CircuitBreaker:
    """CLOSED ──(N failures)──▶ OPEN ──(recovery_timeout)──▶ HALF_OPEN
       HALF_OPEN ──(success)──▶ CLOSED ; ──(failure)──▶ OPEN"""

    def __init__(self, name, failure_threshold=3, recovery_timeout=10):
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.failure_count = 0
        self.state = "CLOSED"
        self.opened_at = None
        self._lock = threading.Lock()

    def is_available(self):
        """Non-mutating pre-flight check."""
        with self._lock:
            if self.state == "OPEN":
                return time.time() - self.opened_at >= self.recovery_timeout
            return True

    def allow_request(self):
        """Mutating: OPEN→HALF_OPEN when timeout expired."""
        with self._lock:
            if self.state == "OPEN":
                if time.time() - self.opened_at >= self.recovery_timeout:
                    self.state = "HALF_OPEN"
                    return True
                return False
            return True

    def record_success(self):
        with self._lock:
            self.failure_count = 0
            self.state = "CLOSED"

    def record_failure(self):
        with self._lock:
            self.failure_count += 1
            if self.state == "HALF_OPEN" or self.failure_count >= self.failure_threshold:
                self.state = "OPEN"
                self.opened_at = time.time()


reservation_cb = CircuitBreaker("reservation", failure_threshold=3, recovery_timeout=10)
payment_cb     = CircuitBreaker("payment",     failure_threshold=3, recovery_timeout=10)
loyalty_cb     = CircuitBreaker("loyalty",     failure_threshold=3, recovery_timeout=10)


def _do_request(cb, method, url, **kwargs):
    """CB-protected HTTP call.

    Returns (response, blocked):
      blocked=True  → CB open, request NOT made, caller must fallback.
      blocked=False → request made (response may be None on connection error).
    """
    if not cb.allow_request():
        return None, True
    try:
        r = requests.request(method, url, timeout=10, **kwargs)
    except requests.RequestException:
        cb.record_failure()
        return None, False
    if r.status_code >= 500:
        cb.record_failure()
    else:
        cb.record_success()      # 4xx — сервис жив, это не сбой
    return r, False


# ==================== Helpers ====================
def _err(msg, status):
    return jsonify({"message": msg}), status


def _rollback_payment(payment_uid):
    try:
        requests.post(f"{PAYMENT_URL}/api/v1/payments/{payment_uid}/cancel", timeout=10)
    except requests.RequestException:
        pass


def _assemble_reservation(raw):
    """Reservation + payment. Payment — некритичный: {} при недоступности."""
    r, blocked = _do_request(payment_cb, "GET",
                             f"{PAYMENT_URL}/api/v1/payments/{raw['paymentUid']}")
    base = {
        "reservationUid": raw["reservationUid"],
        "hotel": raw["hotel"],
        "startDate": raw["startDate"],
        "endDate": raw["endDate"],
        "status": raw["status"],
    }
    if blocked or r is None or r.status_code != 200:
        base["payment"] = {}
    else:
        p = r.json()
        base["payment"] = {"status": p.get("status"), "price": p.get("price")}
    return base


# ==================== Retry queue for state-changing ops ====================
_state_retry_queue = queue.Queue()
_RETRY_MAX_ATTEMPTS = 10


def _queue_create_and_succeed(username, data):
    """Rollback сделан; ставим операцию в очередь, возвращаем синтетический успех."""
    synthetic_uid = str(uuid.uuid4())
    _state_retry_queue.put({
        "type": "create",
        "username": username,
        "hotelUid": data["hotelUid"],
        "startDate": data["startDate"],
        "endDate": data["endDate"],
        "syntheticUid": synthetic_uid,
        "attempt": 0,
    })
    return jsonify({
        "reservationUid": synthetic_uid,
        "hotelUid": data["hotelUid"],
        "startDate": data["startDate"],
        "endDate": data["endDate"],
        "discount": 0,
        "status": "PAID",
        "payment": {"status": "PAID", "price": 0},
    }), 200


def _queue_delete_and_succeed(username, reservation_uid):
    """Rollback best-effort; ставим операцию в очередь, возвращаем 204."""
    _state_retry_queue.put({
        "type": "delete",
        "username": username,
        "reservationUid": reservation_uid,
        "attempt": 0,
    })
    return "", 204


def _execute_create(item):
    """Повторное выполнение create. True = успех или permanent client error."""
    username = item["username"]
    try:
        r, blocked = _do_request(reservation_cb, "GET",
                                 f"{RESERVATION_URL}/api/v1/hotels/{item['hotelUid']}")
        if blocked or r is None:
            return False
        if r.status_code == 404:
            return True                       # permanent
        if r.status_code != 200:
            return r.status_code < 500        # 4xx → drop, 5xx → retry
        hotel = r.json()

        r, blocked = _do_request(loyalty_cb, "GET", f"{LOYALTY_URL}/api/v1/loyalty",
                                 headers={"X-User-Name": username})
        if blocked or r is None:
            return False
        if r.status_code == 404:
            return True
        if r.status_code != 200:
            return r.status_code < 500
        discount = int(r.json()["discount"])

        sd = date.fromisoformat(item["startDate"])
        ed = date.fromisoformat(item["endDate"])
        nights = (ed - sd).days
        total = hotel["price"] * nights
        final_price = math.ceil(total * (100 - discount) / 100)

        r, blocked = _do_request(payment_cb, "POST", f"{PAYMENT_URL}/api/v1/payments",
                                 json={"price": final_price})
        if blocked or r is None:
            return False
        if r.status_code != 200:
            return r.status_code < 500
        payment_uid = r.json()["paymentUid"]

        r, blocked = _do_request(reservation_cb, "POST",
                                 f"{RESERVATION_URL}/api/v1/reservations",
                                 headers={"X-User-Name": username},
                                 json={"hotelUid": item["hotelUid"],
                                       "paymentUid": payment_uid,
                                       "startDate": item["startDate"],
                                       "endDate": item["endDate"]})
        if blocked or r is None:
            _rollback_payment(payment_uid)
            return False
        if r.status_code != 200:
            _rollback_payment(payment_uid)
            return r.status_code < 500
        reservation_uid = r.json()["reservationUid"]

        r, blocked = _do_request(loyalty_cb, "POST",
                                 f"{LOYALTY_URL}/api/v1/loyalty/increment",
                                 headers={"X-User-Name": username})
        if blocked or r is None or not (200 <= r.status_code < 300):
            _rollback_payment(payment_uid)
            try:
                requests.delete(f"{RESERVATION_URL}/api/v1/reservations/{reservation_uid}",
                                headers={"X-User-Name": username}, timeout=10)
            except requests.RequestException:
                pass
            return False
        return True
    except Exception:
        return False


def _execute_delete(item):
    """Идемпотентный повтор delete. True = готово (или permanent client error)."""
    username = item["username"]
    reservation_uid = item["reservationUid"]
    try:
        r, blocked = _do_request(reservation_cb, "GET",
                                 f"{RESERVATION_URL}/api/v1/reservations/{reservation_uid}",
                                 headers={"X-User-Name": username})
        if blocked or r is None:
            return False
        if r.status_code == 404:
            return True                        # уже нет — считаем выполненным
        if r.status_code != 200:
            return r.status_code < 500
        reservation = r.json()
        payment_uid = reservation["paymentUid"]

        if reservation.get("status") != "CANCELED":
            r, blocked = _do_request(payment_cb, "POST",
                                     f"{PAYMENT_URL}/api/v1/payments/{payment_uid}/cancel")
            if blocked or r is None:
                return False
            if r.status_code not in (200, 404, 409):   # 404/409 — уже отменён
                return r.status_code < 500

            r, blocked = _do_request(reservation_cb, "DELETE",
                                     f"{RESERVATION_URL}/api/v1/reservations/{reservation_uid}",
                                     headers={"X-User-Name": username})
            if blocked or r is None:
                return False
            if r.status_code not in (200, 204, 404):
                return r.status_code < 500

        r, blocked = _do_request(loyalty_cb, "POST",
                                 f"{LOYALTY_URL}/api/v1/loyalty/decrement",
                                 headers={"X-User-Name": username})
        if blocked or r is None:
            return False
        if not (200 <= r.status_code < 300):
            return r.status_code < 500
        return True
    except Exception:
        return False


def _state_retry_worker():
    while True:
        item = _state_retry_queue.get()
        while True:
            item["attempt"] += 1
            try:
                ok = _execute_create(item) if item["type"] == "create" else _execute_delete(item)
            except Exception:
                ok = False
            if ok or item["attempt"] >= _RETRY_MAX_ATTEMPTS:
                break
            time.sleep(min(2 ** min(item["attempt"], 5), 30))


threading.Thread(target=_state_retry_worker, daemon=True).start()


# ==================== EXTERNAL ====================
@app.route("/manage/health", methods=["GET"])
def health():
    return "Up", 200


@app.route("/api/v1/hotels", methods=["GET"])
def get_hotels():
    r, blocked = _do_request(reservation_cb, "GET", f"{RESERVATION_URL}/api/v1/hotels",
                             params=request.args.to_dict())
    if blocked:
        return _err("Reservation service unavailable (circuit open)", 500)
    if r is None:
        return _err("Reservation service unavailable", 500)
    if r.status_code != 200:
        return _err(r.json().get("message", "Error"), r.status_code)
    return jsonify(r.json()), 200


@app.route("/api/v1/loyalty", methods=["GET"])
def get_loyalty():
    username = request.headers.get("X-User-Name")
    if not username:
        return _err("X-User-Name header is required", 400)
    r, blocked = _do_request(loyalty_cb, "GET", f"{LOYALTY_URL}/api/v1/loyalty",
                             headers={"X-User-Name": username})
    if blocked:
        return _err("Loyalty Service unavailable (circuit open)", 503)
    if r is None:
        return _err("Loyalty Service unavailable", 503)
    if r.status_code != 200:
        return _err(r.json().get("message", "Error"), r.status_code)
    return jsonify(r.json()), 200


@app.route("/api/v1/reservations", methods=["GET"])
def list_reservations():
    username = request.headers.get("X-User-Name")
    if not username:
        return _err("X-User-Name header is required", 400)
    r, blocked = _do_request(reservation_cb, "GET", f"{RESERVATION_URL}/api/v1/reservations",
                             headers={"X-User-Name": username})
    if blocked:
        return _err("Reservation service unavailable (circuit open)", 500)
    if r is None:
        return _err("Reservation service unavailable", 500)
    if r.status_code != 200:
        return _err(r.json().get("message", "Error"), r.status_code)
    return jsonify([_assemble_reservation(x) for x in r.json()]), 200


@app.route("/api/v1/reservations/<uuid:reservation_uid>", methods=["GET"])
def get_reservation(reservation_uid):
    username = request.headers.get("X-User-Name")
    if not username:
        return _err("X-User-Name header is required", 400)
    r, blocked = _do_request(reservation_cb, "GET",
                             f"{RESERVATION_URL}/api/v1/reservations/{reservation_uid}",
                             headers={"X-User-Name": username})
    if blocked:
        return _err("Reservation service unavailable (circuit open)", 500)
    if r is None:
        return _err("Reservation service unavailable", 500)
    if r.status_code != 200:
        return _err(r.json().get("message", "Error"), r.status_code)
    return jsonify(_assemble_reservation(r.json())), 200


@app.route("/api/v1/me", methods=["GET"])
def get_me():
    username = request.headers.get("X-User-Name")
    if not username:
        return _err("X-User-Name header is required", 400)

    r_res, blocked = _do_request(reservation_cb, "GET",
                                 f"{RESERVATION_URL}/api/v1/reservations",
                                 headers={"X-User-Name": username})
    if blocked:
        return _err("Reservation service unavailable (circuit open)", 500)
    if r_res is None:
        return _err("Reservation service unavailable", 500)
    if r_res.status_code != 200:
        return _err(r_res.json().get("message", "Error"), r_res.status_code)

    reservations = [_assemble_reservation(x) for x in r_res.json()]

    r_loy, blocked = _do_request(loyalty_cb, "GET", f"{LOYALTY_URL}/api/v1/loyalty",
                                 headers={"X-User-Name": username})
    if blocked or r_loy is None:
        loyalty = {}
    elif r_loy.status_code == 200:
        d = r_loy.json()
        loyalty = {"status": d["status"], "discount": d["discount"],
                   "reservationCount": d["reservationCount"]}
    elif r_loy.status_code == 404:
        return _err("User not found", 404)
    else:
        loyalty = {}

    return jsonify({"reservations": reservations, "loyalty": loyalty}), 200


@app.route("/api/v1/reservations", methods=["POST"])
def create_reservation():
    username = request.headers.get("X-User-Name")
    if not username:
        return _err("X-User-Name header is required", 400)
    data = request.get_json(silent=True) or {}
    hotel_uid = data.get("hotelUid")
    start_date_str = data.get("startDate")
    end_date_str = data.get("endDate")
    if not all([hotel_uid, start_date_str, end_date_str]):
        return _err("hotelUid, startDate, endDate are required", 400)
    try:
        sd = date.fromisoformat(start_date_str)
        ed = date.fromisoformat(end_date_str)
    except (ValueError, TypeError):
        return _err("Invalid date format", 400)
    if sd >= ed:
        return _err("startDate must be before endDate", 400)

    # Pre-flight: любая недоступная система → очередь + синтетический успех
    if not (reservation_cb.is_available()
            and loyalty_cb.is_available()
            and payment_cb.is_available()):
        return _queue_create_and_succeed(username, data)

    # 1. Hotel
    r, blocked = _do_request(reservation_cb, "GET",
                             f"{RESERVATION_URL}/api/v1/hotels/{hotel_uid}")
    if blocked or r is None:
        return _queue_create_and_succeed(username, data)
    if r.status_code == 404:
        return _err("Hotel not found", 400)
    if r.status_code != 200:
        return _err(r.json().get("message", "Error"), r.status_code)
    hotel = r.json()

    # 2. Discount
    
    r, blocked = _do_request(loyalty_cb, "GET", f"{LOYALTY_URL}/api/v1/loyalty",
                             headers={"X-User-Name": username})
    if blocked or r is None:
        return _err("Loyalty Service unavailable", 503)
    #if blocked or r is None:
    #    return _queue_create_and_succeed(username, data)
    if r.status_code != 200:
        return _err(r.json().get("message", "User not found"), r.status_code)
    discount = int(r.json()["discount"])
        
    # 3. Price
    nights = (ed - sd).days
    total = hotel["price"] * nights
    final_price = math.ceil(total * (100 - discount) / 100)

    # 4. Payment
    r, blocked = _do_request(payment_cb, "POST", f"{PAYMENT_URL}/api/v1/payments",
                             json={"price": final_price})
    if blocked or r is None:
        return _queue_create_and_succeed(username, data)
    if r.status_code != 200:
        return _err(r.json().get("message", "Payment error"), r.status_code)
    payment = r.json()
    payment_uid = payment["paymentUid"]

    # 5. Reservation
    r, blocked = _do_request(reservation_cb, "POST",
                             f"{RESERVATION_URL}/api/v1/reservations",
                             headers={"X-User-Name": username},
                             json={"hotelUid": hotel_uid,
                                   "paymentUid": payment_uid,
                                   "startDate": start_date_str,
                                   "endDate": end_date_str})
    if blocked or r is None:
        _rollback_payment(payment_uid)
        return _queue_create_and_succeed(username, data)
    if r.status_code != 200:
        _rollback_payment(payment_uid)
        return _err(r.json().get("message", "Reservation error"), r.status_code)
    reservation_uid = r.json()["reservationUid"]

    # 6. Loyalty increment
    r, blocked = _do_request(loyalty_cb, "POST",
                             f"{LOYALTY_URL}/api/v1/loyalty/increment",
                             headers={"X-User-Name": username})
    if blocked or r is None or not (200 <= r.status_code < 300):
        _rollback_payment(payment_uid)
        try:
            requests.delete(f"{RESERVATION_URL}/api/v1/reservations/{reservation_uid}",
                            headers={"X-User-Name": username}, timeout=10)
        except requests.RequestException:
            pass
        return _queue_create_and_succeed(username, data)

    return jsonify({
        "reservationUid": reservation_uid,
        "hotelUid": hotel_uid,
        "startDate": start_date_str,
        "endDate": end_date_str,
        "discount": discount,
        "status": "PAID",
        "payment": {"status": payment.get("status", "PAID"),
                    "price": payment.get("price", final_price)},
    }), 200


@app.route("/api/v1/reservations/<uuid:reservation_uid>", methods=["DELETE"])
def delete_reservation(reservation_uid):
    username = request.headers.get("X-User-Name")
    if not username:
        return _err("X-User-Name header is required", 400)
    reservation_uid_s = str(reservation_uid)

    # Pre-flight
    if not (reservation_cb.is_available()
            and payment_cb.is_available()
            and loyalty_cb.is_available()):
        return _queue_delete_and_succeed(username, reservation_uid_s)

    # 1. Fetch reservation
    r, blocked = _do_request(reservation_cb, "GET",
                             f"{RESERVATION_URL}/api/v1/reservations/{reservation_uid_s}",
                             headers={"X-User-Name": username})
    if blocked or r is None:
        return _queue_delete_and_succeed(username, reservation_uid_s)
    if r.status_code == 404:
        return _err("Reservation not found", 404)
    if r.status_code != 200:
        return _err(r.json().get("message", "Error"), r.status_code)
    reservation = r.json()
    if reservation.get("status") == "CANCELED":
        return _err("Reservation already canceled", 409)
    payment_uid = reservation["paymentUid"]

    # 2. Cancel payment
    r, blocked = _do_request(payment_cb, "POST",
                             f"{PAYMENT_URL}/api/v1/payments/{payment_uid}/cancel")
    if blocked or r is None:
        return _queue_delete_and_succeed(username, reservation_uid_s)
    if r.status_code != 200:
        return _err(r.json().get("message", "Payment cancel failed"), r.status_code)

    # 3. Mark reservation CANCELED
    r, blocked = _do_request(reservation_cb, "DELETE",
                             f"{RESERVATION_URL}/api/v1/reservations/{reservation_uid_s}",
                             headers={"X-User-Name": username})
    if blocked or r is None:
        # payment уже отменён — true rollback невозможен; очередь
        return _queue_delete_and_succeed(username, reservation_uid_s)

    # 4. Decrement loyalty
    r, blocked = _do_request(loyalty_cb, "POST",
                             f"{LOYALTY_URL}/api/v1/loyalty/decrement",
                             headers={"X-User-Name": username})
    if blocked or r is None or not (200 <= r.status_code < 300):
        return _queue_delete_and_succeed(username, reservation_uid_s)

    return "", 204


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080)
