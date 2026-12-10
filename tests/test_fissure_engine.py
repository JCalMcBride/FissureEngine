import unittest
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, patch

from fissure_engine.fissure_engine import FissureEngine


def world_state_date(value):
    return {'$date': {'$numberLong': str(int(value.timestamp() * 1000))}}


class FissureRefreshTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.engine = FissureEngine()
        self.now = datetime.now().replace(microsecond=0)

    def mission(self, node, modifier='VoidT1', **fields):
        return {
            'Node': node,
            'Modifier': modifier,
            'Activation': world_state_date(self.now - timedelta(minutes=5)),
            'Expiry': world_state_date(self.now + timedelta(hours=1)),
            **fields,
        }

    async def refresh(self, active_missions, void_storms=()):
        world_state = {'ActiveMissions': active_missions, 'VoidStorms': list(void_storms)}
        with patch.object(self.engine, 'get_world_state', new=AsyncMock(return_value=world_state)):
            return await self.engine.build_fissure_list()

    async def test_unknown_node_and_era_use_internal_names(self):
        await self.refresh([
            self.mission('FutureNode123', 'VoidT99', MissionType='MT_NEW_MISSION'),
            self.mission('SolNode401'),
        ])

        known, unknown = self.engine.get_fissures()
        self.assertEqual((known.node, known.mission, known.era, known.tier), ('Hepit', 'Capture', 'Lith', 1))
        self.assertEqual((unknown.node, unknown.mission, unknown.era, unknown.tier),
                         ('FutureNode123', 'MT_NEW_MISSION', 'VoidT99', 5))
        self.assertEqual((unknown.planet, unknown.tileset, unknown.enemy), ('N/A', 'N/A', 'N/A'))

    async def test_missing_fields_display_na(self):
        valid_expiry = self.now + timedelta(hours=1)
        await self.refresh([self.mission('SolNode401')], [{'Expiry': world_state_date(valid_expiry)}])

        storm, = self.engine.get_fissures(fissure_type=FissureEngine.FISSURE_TYPE_VOID_STORMS)
        self.assertEqual((storm.node, storm.mission, storm.era, storm.tier), ('N/A', 'N/A', 'N/A', 5))
        self.assertEqual(storm.expiry, valid_expiry)
        self.assertEqual(self.engine.get_fields([storm], [('dates', '{activation} | {duration}')]),
                         {'dates': [['N/A | N/A']]})

        await self.refresh([{'Node': 'SolNode401', 'Modifier': 'VoidT1'}])
        fissure, = self.engine.get_fissures()
        fields = [('dates', '{expiry} | {expiry:%H:%M} | {activation:%H:%M}')]
        self.assertEqual(self.engine.get_fields([fissure], fields), {'dates': [['N/A | N/A | N/A']]})
        self.assertFalse(self.engine.get_soonest_expiry())
        self.assertFalse(self.engine.get_last_expiry())

    async def test_known_railjack_node_without_tileset_displays_na(self):
        storm_record = self.mission('CrewBattleNode512', ActiveMissionTier='VoidT1')
        del storm_record['Modifier']
        await self.refresh([], [storm_record])

        storm, = self.engine.get_fissures(fissure_type=FissureEngine.FISSURE_TYPE_VOID_STORMS)
        self.assertEqual((storm.node, storm.planet, storm.enemy), ('Orvin-Haarc', 'Venus Proxima', 'Corpus'))
        self.assertEqual(self.engine.get_fields([storm], [('tileset', '{tileset}')]), {'tileset': [['N/A']]})

    async def test_explicit_false_hard_flag_is_normal(self):
        await self.refresh([self.mission('SolNode401', Hard=False)])

        fissure, = self.engine.get_fissures()
        self.assertEqual(fissure.fissure_type, FissureEngine.FISSURE_TYPE_NORMAL)

    async def test_tau_fissures_use_bundled_metadata(self):
        await self.refresh([
            self.mission('TauNode124', 'VoidT6', MissionType='MT_SURVIVAL', Hard=True),
            self.mission('TauNode155', 'VoidT6', MissionType='MT_DEFENSE'),
            self.mission('TauNode156', 'VoidT6', MissionType='MT_CONVOY_DEFENSE'),
        ])

        fissures = self.engine.get_fissures(era='Omnia')
        self.assertEqual({
            (fissure.node, fissure.mission, fissure.planet, fissure.tier, fissure.enemy, fissure.tileset)
            for fissure in fissures
        }, {
            ('Survival', 'Survival', 'Fornax', 5, 'Fornax Drowners', 'Fornax'),
            ('Coral', 'Harvest', 'Perita', 5, 'Sump Dazannah', 'Tau Perita'),
            ('Basalt', 'Convoy', 'Perita', 5, 'Sump Dazannah', 'Tau Perita'),
        })

    async def test_parse_error_keeps_previous_snapshot_and_seen_fissures(self):
        await self.refresh([self.mission('SolNode401')])
        previous_fissures = self.engine.get_fissures()
        previous_updates = self.engine.get_updates_since(self.now - timedelta(hours=1))
        new_mission = self.mission('SolNode26')
        parsed_node = self.engine.get_node_data('SolNode26')

        with patch.object(self.engine, 'get_node_data', side_effect=[parsed_node, RuntimeError('parse failure')]):
            with self.assertRaisesRegex(RuntimeError, 'parse failure'):
                await self.refresh([new_mission, self.mission('FutureNode123')])

        self.assertEqual(self.engine.get_fissures(), previous_fissures)
        self.assertEqual(self.engine.get_updates_since(self.now - timedelta(hours=1)), previous_updates)
        new_fissures, changed_types = await self.refresh([new_mission])
        self.assertEqual(new_fissures, self.engine.get_fissures())
        self.assertEqual(changed_types, [FissureEngine.FISSURE_TYPE_NORMAL])
