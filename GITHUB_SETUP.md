# How to Upload This Project to GitHub

Follow these steps to publish your project to GitHub.

---

## Step 1 — Create a Repository on GitHub

1. Go to [https://github.com/new](https://github.com/new)
2. Set **Repository name**: `iota-mysticeti-blockchain`
3. Set visibility: **Public** (or Private)
4. **Do NOT** check "Add a README file" (we already have one)
5. Click **Create repository**

---

## Step 2 — Install Git (if not already installed)

```bash
# Ubuntu / Debian
sudo apt install git

# Windows — download from https://git-scm.com
```

---

## Step 3 — Configure Git (first-time setup)

```bash
git config --global user.name "Your Name"
git config --global user.email "your@email.com"
```

---

## Step 4 — Initialize and Push the Project

Open a terminal inside the `iota-mysticeti-blockchain/` folder, then run:

```bash
# Initialize git
git init

# Add all files
git add .

# First commit
git commit -m "Initial commit: IOTA MIoT-Blockchain with Modified Mysticeti"

# Link to your GitHub repository (replace <your-username>)
git remote add origin https://github.com/<your-username>/iota-mysticeti-blockchain.git

# Push to GitHub
git branch -M main
git push -u origin main
```

---

## Step 5 — Authenticate

When prompted for username/password, use your **GitHub Personal Access Token** (PAT) as the password:

1. Go to GitHub → Settings → Developer settings → Personal access tokens → Tokens (classic)
2. Click **Generate new token**
3. Select scopes: `repo`
4. Copy the token and paste it when prompted

---

## Step 6 — Verify

Visit `https://github.com/<your-username>/iota-mysticeti-blockchain` — your project should be live!

---

## Optional — Add the PDF Report

```bash
cp /path/to/Phase_2_Review_3_Report.pdf docs/Phase_2_Report.pdf
git add docs/Phase_2_Report.pdf
git commit -m "Add Phase 2 research report"
git push
```
