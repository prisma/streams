"""CI runs the interim issuer's real-binary end-to-end test (public-beta B7 / X1(a)).

Owner decision X1(a) of 2026-10-12 (docs/reviews/2026-09-hardening/README.md)
places an issuer end-to-end step on the release binaries beside cell-admin's in
the `sdk-package` job. Without it, `bun test ./deploy/issuer` skips the opt-in
`e2e.test.ts` (which requires `ISSUER_E2E_BIN_DIR`). This test holds the job to
running `deploy/issuer/e2e.test.ts` against `target/release` after the Composer
entries and Layer B tiny manifest steps.
"""
import unittest

from common import ROOT
from test_composer_ci import commands, first_running
from test_sdk_runtimes import sdk_package_steps

ISSUER_REAL_E2E = 'ISSUER_E2E_BIN_DIR=target/release bun test ./deploy/issuer/e2e.test.ts'
CELL_ADMIN_E2E = 'CELL_ADMIN_E2E_BIN_DIR=target/release bun test ./deploy/cell-admin/e2e.test.ts'
LAYER_B_E2E = 'TENANTS_E2E_BIN_DIR=target/release bun test ./bench/k2cost/tenants.e2e.test.ts'


class IssuerRealBinaryE2eInCi(unittest.TestCase):
    def setUp(self):
        self.steps = sdk_package_steps((ROOT / '.github/workflows/ci.yml').read_text())

    def test_the_sdk_package_job_runs_the_issuers_real_binary_e2e_after_cell_admin_and_layer_b(self):
        cell_admin = first_running(self.steps, CELL_ADMIN_E2E)
        layer_b = first_running(self.steps, LAYER_B_E2E)
        issuer = first_running(self.steps, ISSUER_REAL_E2E)
        self.assertIsNotNone(cell_admin, 'no cell-admin end-to-end step')
        self.assertIsNotNone(layer_b, 'no Layer B tiny manifest end-to-end step')
        self.assertIsNotNone(issuer, f'missing issuer real-binary e2e step: {ISSUER_REAL_E2E}')
        self.assertGreater(issuer, cell_admin)
        self.assertGreater(issuer, layer_b)
        self.assertEqual(commands(self.steps[issuer]), [ISSUER_REAL_E2E])


if __name__ == '__main__':
    unittest.main()
