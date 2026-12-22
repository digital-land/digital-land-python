import shapely.wkt
from .wkt import WktDataType
from shapely.geometry import Point


class PointDataType(WktDataType):
    def normalise(
        self, values, default="", issues=None, boundary=None, check_boundary=True
    ):
        log_value = ",".join(values) if isinstance(values, list) else values
        try:
            # Try to load the value as WKT
            point = shapely.wkt.loads(values)
            if not isinstance(point, Point):
                issues.log(
                    "Unexpected geom type", log_value, "Geometry must be a point"
                )
                return ""
        except shapely.errors.ShapelyError:
            # If loading as WKT fails, assume it's a pair of coordinates
            try:
                point = Point(float(values[0]), float(values[1]))
            except Exception:
                issues.log(
                    "invalid WKT",
                    log_value,
                    "Geometry must be in Well-Known Text (WKT) format",
                )
                return default

        # Normalize the point representation
        point = super().normalise(
            point, issues=issues, boundary=boundary, check_boundary=check_boundary
        )
        if not point:
            return default
        return point
