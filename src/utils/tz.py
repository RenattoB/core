import datetime as dt
import pytz

try:
    from pycolines.core.utils.catalogs import get_current_conf
except ModuleNotFoundError:
    from src.utils.databricks import get_current_conf


def get_current_date() -> dt.datetime:
    conf = get_current_conf()
    tz = pytz.timezone(
        pytz.country_timezones[conf.country_cd][0],
    )
    return dt.datetime.now(tz=tz)

def get_current_date_str(format_string = "%Y-%m-%d") -> str:
    return get_current_date().strftime(format_string)

def days_to_subtract(days_to_subtract: int) -> dt.datetime:
    current_date = get_current_date()
    previous_date = current_date - dt.timedelta(days=days_to_subtract)
    return previous_date

def get_timezone_for_country() -> str:
    conf = get_current_conf()
    return pytz.country_timezones.get(conf.country_cd, 'UTC')[0]
