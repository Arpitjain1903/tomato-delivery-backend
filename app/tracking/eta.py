import math

from app.core.config import settings
from app.orders.models import OrderStatus

EARTH_RADIUS_KM = 6371.0


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance between two GPS coordinates in kilometers."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)

    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
    return EARTH_RADIUS_KM * c


def compute_eta_minutes(
    status: str,
    rider_location: dict[str, float] | None,
    restaurant_lat: float,
    restaurant_lng: float,
    drop_lat: float,
    drop_lng: float,
    avg_speed_kmh: float | None = None,
) -> float | None:
    """Compute ETA in minutes using haversine distance / configurable speed.

    - DELIVERED -> 0.0
    - CANCELLED -> None
    - PICKED_UP -> rider -> drop (if rider location available, else restaurant -> drop)
    - Before PICKED_UP -> rider -> restaurant + restaurant -> drop (pickup leg included!)
      when rider location is available; else restaurant -> drop.
    """
    if status == OrderStatus.DELIVERED.value:
        return 0.0
    if status == OrderStatus.CANCELLED.value:
        return None

    speed = avg_speed_kmh if avg_speed_kmh is not None else settings.avg_speed_kmh
    if speed <= 0:
        return None

    if rider_location is not None:
        r_lat = rider_location["lat"]
        r_lng = rider_location["lng"]
        if status == OrderStatus.PICKED_UP.value:
            dist_km = haversine_km(r_lat, r_lng, drop_lat, drop_lng)
        else:
            pickup_leg = haversine_km(r_lat, r_lng, restaurant_lat, restaurant_lng)
            drop_leg = haversine_km(restaurant_lat, restaurant_lng, drop_lat, drop_lng)
            dist_km = pickup_leg + drop_leg
    else:
        dist_km = haversine_km(restaurant_lat, restaurant_lng, drop_lat, drop_lng)

    minutes = (dist_km / speed) * 60.0
    return round(minutes, 1)
