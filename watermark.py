

from datetime import date, timedelta

from config import FIRST_LOAD_START_DATE, DELAY_DAYS


def calculate_extraction_window(last_successful_date, today=None):
    """
    Calculate the date range to extract for one town.

    Parameters:
        last_successful_date: Last successfully processed date,
                              or None for a first load.
        today: Optional date for testing.

    Returns:
        Tuple containing (start_date, end_date).
        Returns None if there is no new data to extract.
    """

    if today is None:
        today = date.today()

    end_date = today - timedelta(days=DELAY_DAYS)

    if last_successful_date is None:
        start_date = date.fromisoformat(FIRST_LOAD_START_DATE)
    else:
        start_date = last_successful_date + timedelta(days=1)

    # No new dates available
    if start_date > end_date:
        return None

    return start_date, end_date
