import { Router } from 'express';
import { simulateAlert } from '../controllers/alert.controller.js';

const router = Router();

router.post('/simulate', simulateAlert);

export default router;
