from services.pay_estimate_service import compute_adjustment, fmt_hours, parse_hours


def test_parse_hours():
    assert parse_hours("9:10") == 550
    assert parse_hours("5:05") == 305
    assert parse_hours("8") == 480
    assert parse_hours("8,5") == 510
    assert parse_hours("") is None
    for bad in ("abc", "5:75", "30:00"):
        try:
            parse_hours(bad)
            assert False, bad
        except ValueError:
            pass


def test_fmt_hours():
    assert fmt_hours(550) == "9:10"
    assert fmt_hours(305) == "5:05"


def test_adjustment_same_hours_no_alert():
    r = compute_adjustment(550, 550, 0, 3000)
    assert r["amount"] == 0 and r["alert"] is False


def test_adjustment_tolerance_5_min():
    assert compute_adjustment(550, 554, 0, 3000)["alert"] is False
    assert compute_adjustment(550, 555, 0, 3000)["alert"] is True
    assert compute_adjustment(550, 545, 0, 3000)["alert"] is True


def test_adjustment_amount_and_consumptions():
    r = compute_adjustment(300, 360, 1500, 3000)  # 1 h de mas = +3000, consumo -1500
    assert r["hours_amount"] == 3000 and r["amount"] == 1500 and r["alert"] is True
    r = compute_adjustment(300, 240, 0, 3000)
    assert r["amount"] == -3000


def test_consumption_alone_alerts():
    r = compute_adjustment(300, 300, 800, 3000)
    assert r["alert"] is True and r["amount"] == -800