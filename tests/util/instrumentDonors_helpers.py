from unittest import mock

from snapred.backend.data.source.InstrumentDonors import InstrumentDonors


def mockInstrumentDonors(donor: str = "donor") -> InstrumentDonors:
    """`InstrumentDonors` whose `fetch` returns `donor`: its `instrumentFor` is the real one."""
    donors = mock.create_autospec(InstrumentDonors, instance=True)
    donors.fetch.return_value = donor
    donors.instrumentFor.side_effect = lambda item: InstrumentDonors.instrumentFor(donors, item)
    return donors
