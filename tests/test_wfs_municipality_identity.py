import unittest

from mosidi_importservice.wfs_municipality_identity import (
    MunicipalityIdentityError, validate_municipality_identity,
)


class MunicipalityIdentityTests(unittest.TestCase):
    def setUp(self):
        self.source = {"ags": "12072053", "ars": "120725204053", "gem_name": "Dahme/Mark"}
        self.target = {"ags": "12072053", "ars": "120725204053", "gen": "Dahme/Mark", "gf": 4}

    def test_equal_identity_and_unicode_normalization(self):
        self.assertEqual(validate_municipality_identity(self.source, self.target, allowed_ags_prefix="12"),
                         "12072053")
        self.source["gem_name"] = "  Schönewalde  "
        self.target["gen"] = "SCHO\u0308NEWALDE"
        self.assertEqual(validate_municipality_identity(self.source, self.target, allowed_ags_prefix="12"),
                         "12072053")

    def test_different_ars_or_name_is_not_treated_as_same_target(self):
        for field, value in (("ars", "120725205053"), ("gen", "Andere Gemeinde")):
            with self.subTest(field=field):
                target = {**self.target, field: value}
                with self.assertRaises(MunicipalityIdentityError):
                    validate_municipality_identity(self.source, target, allowed_ags_prefix="12")

    def test_invalid_key_scope_land_classification_or_missing_name_fails(self):
        cases = [({**self.source, "ags": 12072053}, self.target, "12"),
                 ({**self.source, "ars": "120725204054"}, self.target, "12"),
                 (self.source, {**self.target, "gf": 2}, "12"),
                 (self.source, {**self.target, "gf": True}, "12"),
                 (self.source, {**self.target, "gen": None}, "12"),
                 (self.source, self.target, "13"),
                 (self.source, self.target, "")]
        for source, target, prefix in cases:
            with self.subTest(source=source, target=target, prefix=prefix):
                with self.assertRaises(MunicipalityIdentityError):
                    validate_municipality_identity(source, target, allowed_ags_prefix=prefix)


if __name__ == "__main__":
    unittest.main()
