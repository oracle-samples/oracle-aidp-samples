import hashlib
from io import BytesIO
import unittest
from unittest.mock import Mock
from zipfile import ZipFile

from df2aidp.apply import check_provided_jars
from df2aidp.plan import assess_archive
from df2aidp.target import Target
from df2aidp.verify import validate_evidence
from wheel_fixture import zip_bytes


class ClusterJarTest(unittest.TestCase):
    member = "java/graph.jar"
    jar = zip_bytes({"org/example/Graph.class": b"\xca\xfe\xba\xbe"})
    pin = {"class_name": "org.example.Graph", "sha256": hashlib.sha256(jar).hexdigest(),
           "spark_version": "3.5.0", "scala_binary": "2.12", "workspace_path": "/Workspace/libs/graph.jar"}

    def assess(self, pins, contents):
        target = Target.from_config({"provided_jars": pins})
        with ZipFile(BytesIO(zip_bytes(contents))) as archive:
            _, libs, findings, _ = assess_archive(archive, target, "notebook")
        return [(lib.path, lib.action) for lib in libs], findings

    def test_only_an_exact_reviewed_standalone_jar_is_resolved(self):
        contents = {self.member: self.jar, "java/other.jar": self.jar}
        libs, findings = self.assess({self.member: self.pin}, contents)
        self.assertEqual(libs, [("java/other.jar", "review")])
        self.assertFalse(findings)
        for pin in ({**self.pin, "sha256": "f" * 64}, {**self.pin, "class_name": "org.example.Other"}):
            with self.subTest(pin=pin):
                libs, findings = self.assess({self.member: pin}, contents)
                self.assertIn((self.member, "review"), libs)
                self.assertTrue(findings)
        self.assertTrue(self.assess({self.member: self.pin}, {})[1])
        with self.assertRaises(ValueError):
            Target.from_config({"provided_jars": {self.member: {**self.pin, "workspace_path": "/Workspace/../graph.jar"}}})

    def test_registration_state_workspace_hash_and_actual_class_origin_are_checked(self):
        target = {"provided_jars": {self.member: self.pin}}
        dest = {"spark_version": "3.5.0"}
        client = Mock()
        registration = {"type": "WORKSPACE_FILE", "path": self.pin["workspace_path"], "status": "INSTALLED"}
        client.libraries.return_value = [registration]
        client.object_info.return_value = ("FILE", self.pin["sha256"])
        check_provided_jars(client, target, dest)
        with self.assertRaisesRegex(ValueError, "Spark version"):
            check_provided_jars(client, target, {"spark_version": "3.4.0"})
        client.libraries.return_value = [{**registration, "status": "INSTALL_ON_RESTART"}]
        with self.assertRaisesRegex(ValueError, "must be installed"):
            check_provided_jars(client, target, dest)
        client.libraries.return_value = [registration]
        client.object_info.return_value = ("FILE", "0" * 64)
        with self.assertRaisesRegex(ValueError, "differs"):
            check_provided_jars(client, target, dest)
        evidence = {"phase": "probe", "passed": True, "jvm_libraries": {self.member: {"sha256": "0" * 64}}}
        with self.assertRaisesRegex(ValueError, "class origin"):
            validate_evidence(evidence, {**target, "outputs": []})
