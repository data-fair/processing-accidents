import { strict as assert } from 'node:assert'
import { it, describe } from 'node:test'
import os from 'node:os'
import path from 'node:path'
import fs from 'fs-extra'
import { csv2json } from 'json-2-csv'
import type { ProcessingConfig } from '../types/processingConfig/index.ts'
import process, { listYears, OUTPUT_FILE } from '../lib/process.ts'
import { datasetMetadata } from '../lib/metadata.ts'
import { communeCode } from '../lib/processFormat2018.ts'

import processingConfigSchema from '../processing-config-schema.json' with { type: 'json' }

const log = { step: async () => {}, task: async () => {}, progress: async () => {}, info: async () => {}, debug: async () => {}, warning: async () => {}, error: async () => {} }

// test-it/resources holds one 2024 accident between two bicycles, extracted from the real BAAC files,
// plus a pedestrian (catu 3, locp " -1") attached to one of the bicycles
const runOnResources = async (processingConfig: Partial<ProcessingConfig> = {}, prepareDir?: (dir: string) => Promise<void>) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'processing-accidents-'))
  await fs.copy(path.join(import.meta.dirname, 'resources'), dir)
  await prepareDir?.(dir)
  await process({ datasetMode: 'create', ...processingConfig } as ProcessingConfig, dir, log)
  const lines = (await fs.readFile(path.join(dir, OUTPUT_FILE), 'utf8')).split('\n').filter(Boolean)
  await fs.remove(dir)
  return lines
}

describe('Accidents processing', () => {
  it('should expose a processing config schema for users', async () => {
    assert.equal(processingConfigSchema.type, 'object')
  })

  it('should list the years from the downloaded caracteristiques files', async () => {
    assert.deepEqual(await listYears(path.join(import.meta.dirname, 'resources')), [2024])
  })

  // since 2019 a cyclist has locp " -1" (empty in 2018), not "0": the pedestrian test relies on catu
  it('should keep the cyclists and drop the pedestrian they hit', async () => {
    const lines = await runOnResources()
    assert.equal(lines.length, 3)
    assert.ok(lines[1].startsWith('202400000014,2024-03-25,2024,mars,lundi,15:10,75,75119,'))
  })

  it('should filter on the department', async () => {
    assert.equal((await runOnResources({ filter: 75 })).length, 3)
    assert.equal((await runOnResources({ filter: 56 })).length, 1)
  })

  it('should keep e-bikes and personal mobility devices and type the vehicle', async () => {
    const lines = await runOnResources({}, async (dir) => {
      const file = path.join(dir, 'vehicules-2024.csv')
      const content = await fs.readFile(file, 'utf8')
      await fs.writeFile(file, content.replace('"Z01";"2";"1"', '"Z01";"2";"80"').replace('"A01";"2";"1"', '"A01";"2";"50"'))
    })
    const rows = await csv2json(lines.join('\n')) as Record<string, unknown>[]
    assert.deepEqual(rows.map(r => String(r.catv)).sort(), ['50', '80'])
  })

  it('should keep only the configured vehicle types, the others counting as other vehicles', async () => {
    const lines = await runOnResources({ vehicleTypes: ['1'] }, async (dir) => {
      const file = path.join(dir, 'vehicules-2024.csv')
      await fs.writeFile(file, (await fs.readFile(file, 'utf8')).replace('"Z01";"2";"1"', '"Z01";"2";"80"'))
    })
    const rows = await csv2json(lines.join('\n')) as Record<string, unknown>[]
    assert.deepEqual(rows.map(r => [r.catv, String(r.typevehicules)]), [[undefined, '80']])
  })

  it('should build INSEE commune codes from the 2005-2018 split columns', () => {
    assert.equal(communeCode('750', '12'), '75112')
    assert.equal(communeCode('750', '112'), '75112')
    assert.equal(communeCode('750', '56'), '75056')
    assert.equal(communeCode('590', '350'), '59350')
    assert.equal(communeCode('201', '4'), '2A004')
    assert.equal(communeCode('971', '20'), '97120')
  })

  it('should describe the kept vehicle types in the metadata', () => {
    const bicycles = datasetMetadata(new Set(['1']), [2005, 2025])
    assert.deepEqual(bicycles.keywords, ['accidents de la route', 'sécurité routière', 'accidentologie', 'BAAC', 'vélo', 'cyclistes'])
    assert.ok(bicycles.description.includes('ne figurent pas dans ce jeu'))
    assert.deepEqual(bicycles.temporal, { start: '2005-01-01', end: '2025-12-31' })
    const all = datasetMetadata(new Set(['1', '80', '50', '60']), [2005, 2025], '56')
    assert.ok(all.keywords.includes('micromobilité'))
    assert.ok(!all.description.includes('ne figurent pas dans ce jeu'))
    assert.equal(all.spatial, 'Département 56')
    assert.ok(typeof all.searchTerms === 'string' && all.searchTerms.length <= 1000)
  })
})
