import type { ProviderAdapterError } from "../Errors.ts";
import type { ProviderAdapterShape } from "./ProviderAdapter.ts";

/** Per-instance adapter contract for the Devin CLI driver. */
export interface DevinAdapterShape extends ProviderAdapterShape<ProviderAdapterError> {}
