from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


class WholesaleAlertSoundTests(unittest.TestCase):
    def setUp(self):
        self.routes = (ROOT / "routes" / "wholesale_routes.py").read_text(encoding="utf-8")

    def test_five_selectable_sound_models_are_declared(self):
        for label in (
            "Campana",
            "Doble tono",
            "Beep corto",
            "Triple aviso",
            "Timbre suave",
        ):
            self.assertIn(label, self.routes)
        self.assertIn("SOUND_MODELS", self.routes)

    def test_sound_preferences_are_local_to_browser(self):
        self.assertIn("pora_wh_sound_enabled", self.routes)
        self.assertIn("pora_wh_sound_model", self.routes)
        self.assertIn("window.localStorage", self.routes)
        self.assertIn("Activar sonidos", self.routes)
        self.assertIn("Probar sonido", self.routes)

    def test_preparation_is_visual_and_urgent_overdue_have_sound_logic(self):
        self.assertIn("El aviso de preparación de 8 h es visual", self.routes)
        self.assertIn("a.level === 'URGENT'", self.routes)
        self.assertIn("a.level === 'OVERDUE'", self.routes)
        self.assertIn("OVERDUE_REPEAT_MS = 5 * 60 * 1000", self.routes)
        self.assertNotIn("a.level === 'UPCOMING' &&", self.routes)

    def test_audio_unlock_is_retried_after_user_interaction(self):
        self.assertIn("window.AudioContext || window.webkitAudioContext", self.routes)
        self.assertIn("document.addEventListener('pointerdown', unlockAudio", self.routes)
        self.assertIn("window.setTimeout(refreshAlerts, 150)", self.routes)


if __name__ == "__main__":
    unittest.main()
