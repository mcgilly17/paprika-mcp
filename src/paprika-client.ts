import { gzipSync } from "node:zlib";
import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import type {
  ApiResponse,
  Category,
  GroceryItem,
  Meal,
  Recipe,
  RecipeItem,
} from "./types.js";

const BASE_URL = "https://www.paprikaapp.com/api/v1/sync";
const MAX_RETRIES = 4;
const REQUEST_TIMEOUT_MS = 8000;
const BURST_LIMIT = 8;
const SUSTAINED_DELAY_MS = 3800;
const TARPIT_BACKOFF_MS = 15000;

interface CachedRecipeEntry {
  hash: string;
  recipe: Recipe;
}

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

export class PaprikaClient {
  private authHeader: string;
  private cachePath: string | null;

  // Caches
  private recipeListCache: RecipeItem[] | null = null;
  private recipeCacheByUid = new Map<string, CachedRecipeEntry>();
  private categoriesCache: Category[] | null = null;

  constructor(email: string, password: string) {
    this.authHeader =
      "Basic " + Buffer.from(`${email}:${password}`).toString("base64");
    this.cachePath = this.resolveCachePath(email);
    this.loadDiskCache();
  }

  private resolveCachePath(email: string): string | null {
    if (process.env.PAPRIKA_DISABLE_CACHE === "1") {
      return null;
    }
    const dir =
      process.env.PAPRIKA_CACHE_DIR ||
      path.join(os.homedir(), ".cache", "paprika-mcp");
    const key = createHash("sha256")
      .update(email.toLowerCase())
      .digest("hex")
      .slice(0, 12);
    return path.join(dir, `recipes-${key}.json`);
  }

  private loadDiskCache(): void {
    if (!this.cachePath) return;
    try {
      if (!fs.existsSync(this.cachePath)) return;
      const raw = JSON.parse(fs.readFileSync(this.cachePath, "utf8")) as Record<
        string,
        CachedRecipeEntry
      >;
      if (raw && typeof raw === "object") {
        for (const [uid, entry] of Object.entries(raw)) {
          if (entry && entry.recipe && entry.hash) {
            this.recipeCacheByUid.set(uid, entry);
          }
        }
      }
    } catch {
      // Ignore corrupt cache file; it will be rebuilt incrementally.
    }
  }

  private saveDiskCache(): void {
    if (!this.cachePath) return;
    try {
      fs.mkdirSync(path.dirname(this.cachePath), { recursive: true, mode: 0o700 });
      const obj = Object.fromEntries(this.recipeCacheByUid.entries());
      const tmp = `${this.cachePath}.tmp`;
      fs.writeFileSync(tmp, JSON.stringify(obj), { mode: 0o600 });
      fs.renameSync(tmp, this.cachePath);
    } catch {
      // Non-fatal; in-memory cache still holds recipes.
    }
  }

  private async request<T>(path: string, init?: RequestInit): Promise<T> {
    let lastError: unknown;
    for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
      try {
        const res = await fetch(`${BASE_URL}${path}`, {
          ...init,
          signal: init?.signal ?? AbortSignal.timeout(REQUEST_TIMEOUT_MS),
          headers: {
            Authorization: this.authHeader,
            ...init?.headers,
          },
        });

        if (!res.ok) {
          const text = await res.text().catch(() => "");
          if (
            (res.status === 429 || res.status >= 500) &&
            attempt < MAX_RETRIES
          ) {
            const delay =
              500 * 2 ** attempt + Math.floor(Math.random() * 200);
            await sleep(delay);
            continue;
          }
          throw new Error(`Paprika API ${res.status}: ${text}`);
        }

        const json = (await res.json()) as ApiResponse<T>;
        return json.result;
      } catch (err) {
        lastError = err;
        const isHttpNonRetryable =
          err instanceof Error && err.message.startsWith("Paprika API ");
        if (isHttpNonRetryable || attempt >= MAX_RETRIES) {
          throw err;
        }
        const isTimeout = err instanceof Error && err.name === "TimeoutError";
        const delay = isTimeout
          ? TARPIT_BACKOFF_MS * (attempt + 1)
          : 500 * 2 ** attempt + Math.floor(Math.random() * 200);
        await sleep(delay);
      }
    }
    throw lastError;
  }

  async listRecipes(): Promise<RecipeItem[]> {
    if (this.recipeListCache) return this.recipeListCache;
    const items = await this.request<RecipeItem[]>("/recipes/");
    this.recipeListCache = items;
    return items;
  }

  async getRecipe(
    uid: string,
    options?: { skipDiskSave?: boolean }
  ): Promise<Recipe> {
    const items = await this.listRecipes();
    const item = items.find((r) => r.uid === uid);
    const currentHash = item?.hash;

    const cached = this.recipeCacheByUid.get(uid);
    if (cached && currentHash && cached.hash === currentHash) {
      return cached.recipe;
    }

    const recipe = await this.request<Recipe>(`/recipe/${uid}/`);
    this.recipeCacheByUid.set(uid, {
      hash: recipe.hash || currentHash || "",
      recipe,
    });
    if (!options?.skipDiskSave) {
      this.saveDiskCache();
    }
    return recipe;
  }

  async getAllRecipes(): Promise<Recipe[]> {
    const items = await this.listRecipes();
    const results: Recipe[] = new Array(items.length);
    let networkFetches = 0;

    for (let i = 0; i < items.length; i++) {
      const item = items[i];
      const cached = this.recipeCacheByUid.get(item.uid);
      if (cached && item.hash && cached.hash === item.hash) {
        results[i] = cached.recipe;
        continue;
      }
      if (networkFetches >= BURST_LIMIT) {
        await sleep(SUSTAINED_DELAY_MS);
      }
      results[i] = await this.getRecipe(item.uid, { skipDiskSave: true });
      networkFetches++;
      if (networkFetches % 5 === 0) {
        this.saveDiskCache();
      }
    }

    if (networkFetches > 0) {
      this.saveDiskCache();
    }
    return results;
  }

  async listCategories(): Promise<Category[]> {
    if (this.categoriesCache) return this.categoriesCache;
    const categories = await this.request<Category[]>("/categories/");
    this.categoriesCache = categories;
    return categories;
  }

  async listMeals(): Promise<Meal[]> {
    return this.request<Meal[]>("/meals/");
  }

  async listGroceries(): Promise<GroceryItem[]> {
    return this.request<GroceryItem[]>("/groceries/");
  }

  async createRecipe(
    fields: Partial<Recipe> & { name: string }
  ): Promise<Recipe> {
    const uid = randomUUID().toUpperCase();
    const now = new Date().toISOString().replace("T", " ").slice(0, 19);

    const recipe: Recipe = {
      uid,
      name: fields.name,
      ingredients: fields.ingredients ?? "",
      directions: fields.directions ?? "",
      notes: fields.notes ?? "",
      nutritional_info: fields.nutritional_info ?? "",
      description: fields.description ?? "",
      prep_time: fields.prep_time ?? "",
      cook_time: fields.cook_time ?? "",
      total_time: fields.total_time ?? "",
      servings: fields.servings ?? "",
      difficulty: fields.difficulty ?? "",
      scale: fields.scale ?? null,
      source: fields.source ?? "",
      source_url: fields.source_url ?? "",
      image_url: fields.image_url ?? "",
      photo: null,
      photo_hash: null,
      photo_url: null,
      photo_large: null,
      on_favorites: fields.on_favorites ?? false,
      on_grocery_list: fields.on_grocery_list ?? false,
      in_trash: false,
      is_pinned: fields.is_pinned ?? false,
      rating: fields.rating ?? 0,
      categories: fields.categories ?? [],
      created: now,
      hash: "",
    };

    await this.uploadRecipe(uid, recipe);
    this.invalidateRecipeListCache();
    return recipe;
  }

  async updateRecipe(
    uid: string,
    updates: Partial<Omit<Recipe, "uid" | "hash">>
  ): Promise<Recipe> {
    const existing = await this.getRecipe(uid);
    const updated: Recipe = { ...existing, ...updates, uid, hash: "" };
    await this.uploadRecipe(uid, updated);
    this.invalidateRecipeCache(uid);
    return updated;
  }

  async addGroceryItems(items: GroceryItem[]): Promise<void> {
    const gzipped = gzipSync(Buffer.from(JSON.stringify(items)));
    const formData = new FormData();
    formData.append("data", new Blob([gzipped]), "data.gz");
    await this.request("/groceries/", { method: "POST", body: formData });
  }

  async addMeals(meals: Meal[]): Promise<void> {
    const gzipped = gzipSync(Buffer.from(JSON.stringify(meals)));
    const formData = new FormData();
    formData.append("data", new Blob([gzipped]), "data.gz");
    await this.request("/meals/", { method: "POST", body: formData });
  }

  private async uploadRecipe(uid: string, recipe: Recipe): Promise<void> {
    const gzipped = gzipSync(Buffer.from(JSON.stringify(recipe)));
    const formData = new FormData();
    formData.append("data", new Blob([gzipped]), "data.gz");
    await this.request(`/recipe/${uid}/`, { method: "POST", body: formData });
  }

  private invalidateRecipeListCache(): void {
    this.recipeListCache = null;
  }

  private invalidateRecipeCache(uid: string): void {
    this.recipeCacheByUid.delete(uid);
    this.recipeListCache = null;
    this.saveDiskCache();
  }
}
