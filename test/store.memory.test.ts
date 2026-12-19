import { MemoryStore } from '../src/store.js';
import { storeSuite } from './store-suite.js';

storeSuite('in-memory', async () => new MemoryStore());
