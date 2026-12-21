# Publishing to the extension stores

Everything the stores ask for is ready in this repository:

| What | Where |
|---|---|
| Listing text, permission justifications, reviewer notes | [store/LISTING.md](store/LISTING.md) |
| Screenshots and promo tiles | [store/assets/](store/assets/) (regenerate: `python scripts/build.py browser && python scripts/make_store_assets.py`) |
| Privacy policy | [PRIVACY.md](PRIVACY.md), link: https://github.com/Javid-98/python-pyspark-optimizer/blob/main/PRIVACY.md |
| Packages to upload | the latest [release](https://github.com/Javid-98/python-pyspark-optimizer/releases/latest): `.vsix`, `sparkcheck-chrome-*.zip`, `sparkcheck-firefox-*.zip` |
| Automatic uploads for later versions | [.github/workflows/publish.yml](.github/workflows/publish.yml) |

Accounts, fees and tokens are yours: never commit a token. Put tokens only in
**GitHub → Settings → Secrets and variables → Actions → New repository secret**.

---

## Before the first upload: two IDs that can't change later

1. **VS Code publisher ID.** `extensions/vscode/package.json` has `"publisher": "sparkcheck"`. It must equal
   the publisher ID you create in step A below. If `sparkcheck` is taken, change that one line, commit, and
   make a new release, so the `.vsix` carries the right ID.
2. **Firefox add-on ID.** `scripts/build.py` sets `sparkcheck@sparkcheck.dev`. Firefox ties the listing to this
   ID forever after the first upload. It only needs to look like an email address and be unique; it doesn't
   have to be a real address. Change it now if you prefer another, for example `sparkcheck@javid-98.github.io`.

---

## A. VS Code Marketplace (free)

1. Go to https://marketplace.visualstudio.com/manage, sign in with a Microsoft account, and **Create
   publisher**. The ID must match `publisher` in `extensions/vscode/package.json`.
2. First version, by hand: on that page, **New extension → Visual Studio Code**, and drag in
   `sparkcheck-<version>.vsix` from the release. It is checked and live within minutes.
3. For automatic updates, create a token: https://dev.azure.com → (create an organization if asked) → user
   settings icon → **Personal access tokens → New token**:
   - Organization: **All accessible organizations**
   - Scopes: **Custom defined → Marketplace → Manage**
   - Save it as the repository secret `VSCE_PAT`.

## B. Open VSX: Cursor, VSCodium, Windsurf, Gitpod (free)

1. Sign in at https://open-vsx.org with GitHub, then sign the publisher agreement under your profile.
2. **Settings → Access tokens → Generate**. Save it as the secret `OVSX_PAT`.
3. Create the namespace once (same name as the VS Code publisher):
   ```bash
   npx ovsx create-namespace sparkcheck --pat <your token>
   ```
4. Uploads are automatic from then on (or start the publish workflow by hand, below).

## C. Chrome Web Store ($5, paid once; Edge and Brave users can install from it)

1. Register at https://chrome.google.com/webstore/devconsole and pay the fee.
2. **New item** → upload `sparkcheck-chrome-<version>.zip` from the release.
3. Fill in the tabs with [store/LISTING.md](store/LISTING.md):
   - **Store listing**: description, category, the 3 screenshots, the small promo tile, the icon.
   - **Privacy practices**: single purpose, permission justifications, "no remote code", no data collected,
     privacy policy URL.
   - **Distribution**: Public (or Unlisted to share by link only).
4. **Submit for review.** Review usually takes 1 to 3 days, sometimes longer for a first submission.
5. Optional, for automatic updates: follow
   https://github.com/fregante/chrome-webstore-upload-keys to get a client ID, client secret and refresh
   token, then add the secrets `CHROME_EXTENSION_ID` (shown on the item's page), `CHROME_CLIENT_ID`,
   `CHROME_CLIENT_SECRET` and `CHROME_REFRESH_TOKEN`.

## D. Firefox Add-ons (free)

1. Sign in at https://addons.mozilla.org/developers and choose **Submit a New Add-on**.
2. Choose **On this site** (public listing) or **On your own** (signed, installed from your link).
3. Upload `sparkcheck-firefox-<version>.zip` from the release.
4. When asked whether you use minified or third-party code, say **yes** and paste the reviewer notes from
   [store/LISTING.md](store/LISTING.md) (Pyodide is the unmodified official build; sources are on GitHub).
5. Optional, for automatic updates: https://addons.mozilla.org/developers/addon/api/key/ → generate
   credentials. Save the "JWT issuer" as `AMO_JWT_ISSUER` and the "JWT secret" as `AMO_JWT_SECRET`.

## E. Microsoft Edge Add-ons (free, optional)

Edge users can already install from the Chrome Web Store. For an Edge listing: register at
https://partner.microsoft.com/dashboard/microsoftedge, **Create new extension**, upload the same Chrome zip and
reuse the Chrome listing text. Uploads to Edge are by hand.

---

## Publishing a new version

1. Bump the version in `pyproject.toml`, `src/sparkcheck/__init__.py`, `extensions/vscode/package.json` and
   `extensions/browser/manifest.base.json`, then commit.
2. Tag and push: `git tag -a v0.2.1 -m "v0.2.1" && git push origin v0.2.1`.
3. The **release** workflow builds the packages; when it succeeds, the **publish** workflow uploads them to
   every store whose secrets are set and skips the others. The run summary lists what was published.
4. To publish an existing release again, or after adding secrets: **Actions → publish → Run workflow**, and
   enter the tag.

To approve each store upload before it happens, open **Settings → Environments → stores** and add yourself
as a required reviewer.

Chrome and Firefox review each new version; VS Code Marketplace and Open VSX publish immediately. VS Code
users get updates automatically, and so do Chrome and Firefox users once the extension comes from the store.
