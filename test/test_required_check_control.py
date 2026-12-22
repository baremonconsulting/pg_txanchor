import unittest


class RequiredCheckControl(unittest.TestCase):
    def test_required_check_rejects_failure(self):
        self.fail("Intentional negative control for the required CI check")
