import fs from 'fs-extra'
import path from 'path'
import csv from 'csv-parser'

export type Person = Record<string, string | number>
export interface Vehicle {
  catv?: string
  obs?: string
  obsm?: string
  choc?: string
  manv?: string
  id?: string
  persons?: Person[]
  pedestrians?: Person[]
  [key: string]: unknown
}
export interface Accident {
  date: string
  vehicles: Record<string, Vehicle>
  [key: string]: unknown
}

// light mobility vehicles (catv): bicycle, e-bike (VAE), motorised and non-motorised personal mobility devices (EDP)
export const LIGHT_VEHICLES = new Set(['1', '80', '50', '60'])

export const WEEK_DAYS = ['dimanche', 'lundi', 'mardi', 'mercredi', 'jeudi', 'vendredi', 'samedi']
export const MONTHS = ['janvier', 'février', 'mars', 'avril', 'mai', 'juin', 'juillet', 'août', 'septembre', 'octobre', 'novembre', 'décembre']

export const characteristicsKeys = new Set(['Num_Acc', 'an', 'mois', 'jour', 'hrmn', 'col', 'agg', 'dep', 'com', 'lat', 'long', 'int', 'atm', 'lum'])
export const placeKeys = new Set(['catr', 'circ', 'nbv', 'prof', 'plan', 'lartpc', 'larrout', 'surf', 'infra', 'situ'])
export const personKeys = new Set(['grav', 'sexe', 'an_nais', 'trajet', 'secu', 'secu1', 'secu2', 'secu3', 'locp'])
export const vehicleKeys = new Set(['catv', 'obs', 'obsm', 'choc', 'manv', 'num_veh'])

export const readCsv = (dir: string, file: string, separator: string) => {
  return fs.createReadStream(path.join(dir, file)).pipe(csv({ separator })) as AsyncIterable<Record<string, string>>
}

export const keepLightVehicleAccidents = (accidents: Record<string, Accident>): Accident[] => {
  return Object.values(accidents).filter(accident => {
    return Object.values(accident.vehicles).some(v => LIGHT_VEHICLES.has(v.catv ?? ''))
  })
}

// secu1/secu2/secu3 -> the equipments actually present; 8 (not determinable) only kept in last position
const safetyEquipments = (secu: string[]): string => {
  return secu.map(s => String(s).trim()).filter((s, i) => s !== '-1' && s !== '0' && (s !== '8' || i === 2)).join('/')
}

// files from 2019 on: semicolon separated, secu1/secu2/secu3 columns, codes already final
export default async (year: number, dir: string): Promise<Accident[]> => {
  const accidents: Record<string, Accident> = {}

  for await (const row of readCsv(dir, `caracteristiques-${year}.csv`, ';')) {
    if (row.Num_Acc === undefined) continue
    const accident = accidents[row.Num_Acc] = accidents[row.Num_Acc] || ({ vehicles: {} } as unknown as Accident)
    accident.date = row.an + '-' + row.mois.padStart(2, '0') + '-' + row.jour.padStart(2, '0')
    const date = new Date(accident.date)
    row.jour = WEEK_DAYS[date.getDay()]
    row.mois = MONTHS[date.getMonth()]
    for (const [key, value] of Object.entries(row)) {
      if (characteristicsKeys.has(key)) accident[key] = value
    }
  }

  for await (const row of readCsv(dir, `lieux-${year}.csv`, ';')) {
    if (row.Num_Acc === undefined) continue
    for (const [key, value] of Object.entries(row)) {
      if (placeKeys.has(key)) {
        // nbv is an integer column, the source sometimes has "#VALEURMULTI"
        accidents[row.Num_Acc][key] = (key === 'nbv' && isNaN(Number(value))) ? '' : value
      }
    }
  }

  for await (const row of readCsv(dir, `vehicules-${year}.csv`, ';')) {
    if (row.Num_Acc === undefined) continue
    const vehicle: Vehicle = accidents[row.Num_Acc].vehicles[row.num_veh] = accidents[row.Num_Acc].vehicles[row.num_veh] || {}
    for (const [key, value] of Object.entries(row)) {
      if (vehicleKeys.has(key)) vehicle[key] = value
    }
    vehicle.id = row.Num_Acc + row.num_veh
  }

  for await (const row of readCsv(dir, `usagers-${year}.csv`, ';')) {
    if (row.Num_Acc === undefined) continue
    const accident = accidents[row.Num_Acc]
    const vehicle: Vehicle = accident.vehicles[row.num_veh] = accident.vehicles[row.num_veh] || {}
    vehicle.persons = vehicle.persons || []
    vehicle.pedestrians = vehicle.pedestrians || []
    const person: Person = {}
    for (const [key, value] of Object.entries(row)) {
      if (personKeys.has(key)) person[key] = value
    }
    person.age = Number(row.an_nais) ? Number(accident.date.substring(0, 4)) - Number(row.an_nais) : ''
    person.equipement = safetyEquipments([row.secu1, row.secu2, row.secu3])
    person.secuexist = person.equipement !== '' ? 1 : 2
    // a pedestrian is attached to the vehicle that hit them: catu 3 (locp is not reliably filled)
    if (row.catu.trim() === '3') vehicle.pedestrians.push(person)
    else vehicle.persons.push(person)
  }

  return keepLightVehicleAccidents(accidents)
}
