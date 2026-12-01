"""
OP-3353 / CVE-2026-82492: deduplication column paths are validated in full.

`_resolve_columns` used to validate only the first segment of a column
(``column.split('__', 1)[0]``), so a column could follow foreign keys to any model and
the grouped values of a secret field came back to the client in ``columnValues``.

Behaviour required (reduced backport, no per-relation rights check):

* a path with a secret-looking segment, a reverse relation, or a ``json_ext`` key that
  is not a plain identifier is refused with a ValueError, by both summaries;
* ``first_name`` and a ``json_ext`` key work as before.
"""

from copy import deepcopy
from types import SimpleNamespace
from unittest import mock

from django.test import TestCase

from deduplication.schema import Query
from deduplication.services import (
    get_beneficiary_duplication_aggregation,
    get_benefit_consumption_duplication_aggregation,
)
from deduplication.tests.data.dedup_beneficiary import benefit_plan_data, individuals_data
from deduplication.tests.helpers import LogInHelper
from individual.models import Individual
from social_protection.models import Beneficiary, BeneficiaryStatus, BenefitPlan

UNKNOWN_PAYMENT_CYCLE = "00000000-0000-0000-0000-000000000000"
SECRET_COLUMN = "individual__user_created__i_user__password"


class DeduplicationColumnPathsTest(TestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.creator = LogInHelper().get_or_create_user_api()
        plan_data = deepcopy(benefit_plan_data)
        plan_data["code"] = "OP3353DP"
        cls.bp = BenefitPlan(**plan_data)
        cls.bp.save(username=cls.creator.username)
        for data in individuals_data:
            individual = Individual(**deepcopy(data))
            individual.save(username=cls.creator.username)
            Beneficiary(
                individual=individual,
                benefit_plan=cls.bp,
                status=BeneficiaryStatus.ACTIVE,
                json_ext=individual.json_ext,
            ).save(username=cls.creator.username)

    def _summary(self, columns):
        info = SimpleNamespace(context=SimpleNamespace(user=self.creator))
        with mock.patch.object(Query, "_check_permissions"):
            return Query().resolve_beneficiary_deduplication_summary(
                info, columns=columns, benefit_plan_id=self.bp.id
            )

    # --- refused outright -----------------------------------------------------
    def test_secret_path_is_refused_by_the_beneficiary_service(self):
        with self.assertRaises(ValueError):
            list(get_beneficiary_duplication_aggregation([SECRET_COLUMN], self.bp.id))

    def test_secret_path_is_refused_by_the_beneficiary_summary(self):
        password_hash = self.creator.i_user.password
        self.assertTrue(password_hash)
        try:
            summary = self._summary([SECRET_COLUMN])
        except ValueError:
            return
        values = [row.column_values for row in summary.rows]
        self.assertNotIn(password_hash, repr(values))
        self.fail(f"secret column was accepted: {values!r}")

    def test_private_key_path_is_refused_by_the_beneficiary_service(self):
        with self.assertRaises(ValueError):
            list(get_beneficiary_duplication_aggregation(
                ["individual__user_created__i_user__private_key"], self.bp.id
            ))

    def test_secret_path_is_refused_by_the_benefit_service(self):
        """The payment-cycle summary reads through BenefitConsumption: same refusal."""
        with self.assertRaises(ValueError):
            list(get_benefit_consumption_duplication_aggregation(
                ["user_created__i_user__password"], UNKNOWN_PAYMENT_CYCLE
            ))

    def test_reverse_relation_path_is_refused_by_the_beneficiary_service(self):
        with self.assertRaises(ValueError):
            list(get_beneficiary_duplication_aggregation(
                ["individual__groupindividuals__group__code"], self.bp.id
            ))

    def test_secret_json_key_is_refused_by_the_beneficiary_service(self):
        with self.assertRaises(ValueError):
            list(get_beneficiary_duplication_aggregation(["api_token"], self.bp.id))

    # --- unchanged ------------------------------------------------------------
    def test_first_name_and_json_key_work_as_before(self):
        rows = list(get_beneficiary_duplication_aggregation(
            ["individual__first_name", "k1"], self.bp.id
        ))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["id_count"], 2)
        self.assertEqual(rows[0]["individual__first_name"], "first name 1")
        self.assertEqual(rows[0]["k1"], "k1 v1")

    def test_foreign_key_to_a_non_secret_field_is_still_accepted(self):
        rows = list(get_beneficiary_duplication_aggregation(
            ["individual__first_name", "individual__user_created__username"], self.bp.id
        ))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["individual__user_created__username"], self.creator.username)
