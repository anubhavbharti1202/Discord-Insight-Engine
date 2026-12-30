import unittest
from ops.preflight import check


class DeploymentTests(unittest.TestCase):
    def setUp(self):
        self.env = dict(DB_HOST='pooler', DB_NAME='postgres', DB_USER='writer',
                        DISCORD_GUILD_ID='100', GOOGLE_CLOUD_PROJECT='example')
        self.config = dict(environment='GEN_2', serviceConfig=dict(environmentVariables=self.env))

    def test_existing(self):
        check(self.config, 'example')

    def test_missing_database(self):
        del self.env['DB_HOST']
        self.assertRaises(SystemExit, check, self.config, 'example')

    def test_wrong_project(self):
        self.assertRaises(SystemExit, check, self.config, 'another')

    def test_invalid_guild(self):
        self.env['DISCORD_GUILD_ID'] = '0'
        self.assertRaises(SystemExit, check, self.config, 'example')

    def test_wrong_generation(self):
        self.config['environment'] = 'GEN_1'
        self.assertRaises(SystemExit, check, self.config, 'example')

