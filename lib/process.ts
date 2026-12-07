import fs from 'fs-extra'
import path from 'path'
import { json2csv } from 'json-2-csv'
import type { ProcessingContext } from '@data-fair/lib-common-types/processings.js'
import type { ProcessingConfig } from '#types/processingConfig/index.ts'
import processFormat2018 from './processFormat2018.ts'
import processFormat2021, { LIGHT_VEHICLES, type Vehicle } from './processFormat2021.ts'

export const OUTPUT_FILE = 'accidentsVelo.csv'

let shouldBeStopped = false
export const setShouldBeStopped = (v: boolean) => { shouldBeStopped = v }
export const isStopped = (): boolean => shouldBeStopped

// output columns, in this order; the keys are those of the existing datasets
const columns = [
  // caracteristiques
  'Num_Acc', 'date', 'an', 'mois', 'jour', 'hrmn', 'dep', 'com', 'lat', 'long', 'agg', 'int', 'col', 'lum', 'atm',
  // lieux
  'catr', 'circ', 'nbv', 'prof', 'plan', 'lartpc', 'larrout', 'surf', 'infra', 'situ',
  // usagers
  'grav', 'sexe', 'age', 'trajet', 'secuexist', 'equipement',
  // vehicules
  'catv', 'obs', 'obsm', 'choc', 'manv', 'vehiculeid', 'typevehicules', 'manoeuvehicules', 'numVehicules'
]

const unique = <T>(values: T[]): T[] => [...new Set(values)]

/** Years to process, read from the downloaded caracteristiques files (one per published year). */
export const listYears = async (dir: string): Promise<number[]> => {
  return (await fs.readdir(dir))
    .map(f => f.match(/^caracteristiques-(\d{4})\.csv$/)?.[1])
    .filter((y): y is string => y !== undefined)
    .map(Number)
    .sort((a, b) => a - b)
}

export const keptVehicleTypes = (processingConfig: ProcessingConfig): Set<string> => {
  return new Set(processingConfig.vehicleTypes ?? [...LIGHT_VEHICLES])
}

export default async (processingConfig: ProcessingConfig, dir: string, log: ProcessingContext<ProcessingConfig>['log']): Promise<void> => {
  await log.step('Processing the data')
  const filePath = path.join(dir, OUTPUT_FILE)
  // dep is a string code ("01", "2A", "971"), the filter an integer
  const department = processingConfig.filter ? String(processingConfig.filter).padStart(2, '0') : undefined
  const keptTypes = keptVehicleTypes(processingConfig)
  // with a single vehicle type the column would be constant: leave it out to keep the bicycle-only dataset schema
  const outputColumns = keptTypes.size > 1 ? columns : columns.filter(c => c !== 'catv')
  await fs.writeFile(filePath, outputColumns.join(',') + '\n')

  const years = await listYears(dir)
  await log.info(`Years to process: ${years[0]} to ${years[years.length - 1]}`)
  for (const year of years) {
    if (shouldBeStopped) return
    const accidents = (year < 2019) ? await processFormat2018(year, dir) : await processFormat2021(year, dir)
    const lines: Record<string, unknown>[] = []
    for (const accident of accidents) {
      if (department && accident.dep !== department) continue
      Object.values(accident.vehicles).forEach((vehicle: Vehicle, i, vehicles) => {
        if (!keptTypes.has(vehicle.catv ?? '')) return
        const otherVehicles = vehicles.filter((v, j) => i !== j)
        const otherNotKept = otherVehicles.filter(v => !keptTypes.has(v.catv ?? ''))
        // other vehicles: those not kept, or the other kept ones when there are none
        const others = otherNotKept.length ? otherNotKept : otherVehicles
        for (const person of vehicle.persons ?? []) {
          const line: Record<string, unknown> = {
            ...accident,
            ...person,
            catv: vehicle.catv,
            obs: vehicle.obs,
            obsm: vehicle.obsm,
            choc: vehicle.choc,
            manv: vehicle.manv,
            vehiculeid: vehicle.id,
            typevehicules: unique(others.map(v => v.catv)).join('/'),
            manoeuvehicules: unique(others.map(v => v.manv?.trim())).join('/'),
            numVehicules: others.length
          }
          lines.push(Object.fromEntries(outputColumns.map(c => [c, line[c] ?? ''])))
        }
      })
    }
    if (lines.length > 0) {
      // drop the header line, already written once at the top of the file
      const csv = (await json2csv(lines)).replace(/^(.*\n)/, '')
      await fs.appendFile(filePath, csv + '\n')
      await log.info(`${year}: ${lines.length} victims`)
    } else {
      await log.warning(`${year}: no victim found`)
    }
  }
}
