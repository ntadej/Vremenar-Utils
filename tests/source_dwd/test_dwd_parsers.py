"""Offline tests for DWD forecast parsing."""

from datetime import UTC, datetime, timedelta
from logging import getLogger
from typing import TYPE_CHECKING
from zipfile import ZipFile

if TYPE_CHECKING:
    from pathlib import Path


def test_mosmix_zero_weather_code(tmp_path: Path) -> None:
    """Map zero to dry while keeping missing observations distinct."""
    from vremenar_utils.dwd.parsers import NS, MOSMIXParserFast

    path = tmp_path / "forecast.kmz"
    start = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    times = "".join(
        f"<dwd:TimeStep>{(start + timedelta(hours=i)).isoformat()}</dwd:TimeStep>"
        for i in (1, 2, 3)
    )
    fields = "".join(
        f'<dwd:Forecast dwd:elementName="{key}">'
        "<dwd:value>- - -</dwd:value></dwd:Forecast>"
        for key in MOSMIXParserFast.ELEMENTS
        if key != "ww"
    )
    with ZipFile(path, "w") as archive:
        archive.writestr(
            "forecast.kml",
            f"""<kml xmlns="{NS["kml"]}" xmlns:dwd="{NS["dwd"]}">
            <dwd:ForecastTimeSteps>{times}</dwd:ForecastTimeSteps>
            <Placemark>
              <name>12345</name>
              <Point><coordinates>10,50,100</coordinates></Point>
              <ExtendedData>{fields}
                <dwd:Forecast dwd:elementName="ww">
                  <dwd:value>0 - 5</dwd:value>
                </dwd:Forecast>
              </ExtendedData>
            </Placemark></kml>""",
        )

    parser = MOSMIXParserFast(
        getLogger(__name__),
        path,
        without_station_id_converter=True,
    )
    assert [r["condition"] for r in parser.parse(["12345"])] == ["dry", None, "rain"]
