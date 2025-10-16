#!/bin/bash

set -e  # Exit on error

echo "=========================================="
echo "AWS SQS Batch Client - GitHub Setup"
echo "=========================================="
echo ""

# Color codes
GREEN='\033[0;32m'
BLUE='\033[0;34m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Check prerequisites
echo -e "${BLUE}Checking prerequisites...${NC}"

if ! command -v git &> /dev/null; then
    echo -e "${RED}Error: git is not installed${NC}"
    exit 1
fi

if ! command -v mvn &> /dev/null; then
    echo -e "${RED}Error: Maven is not installed${NC}"
    exit 1
fi

if ! command -v gh &> /dev/null; then
    echo -e "${RED}Warning: GitHub CLI (gh) is not installed${NC}"
    echo "You can install it from: https://cli.github.com/"
    echo "The script will continue, but you'll need to create the repository manually."
    USE_GH_CLI=false
else
    USE_GH_CLI=true
fi

echo -e "${GREEN}✓ Prerequisites check passed${NC}"
echo ""

# Get user input
read -p "Enter your GitHub username: " GITHUB_USERNAME
read -p "Enter repository name [aws-sqs-batch-client]: " REPO_NAME
REPO_NAME=${REPO_NAME:-aws-sqs-batch-client}

read -p "Repository visibility (public/private) [public]: " VISIBILITY
VISIBILITY=${VISIBILITY:-public}

read -p "Enter your name for LICENSE and pom.xml: " AUTHOR_NAME
read -p "Enter your email for LICENSE and pom.xml: " AUTHOR_EMAIL

read -p "Configure git user.name and user.email globally? (y/n) [n]: " CONFIG_GIT
CONFIG_GIT=${CONFIG_GIT:-n}

echo ""
echo -e "${BLUE}Configuration:${NC}"
echo "  GitHub Username: $GITHUB_USERNAME"
echo "  Repository: $REPO_NAME"
echo "  Visibility: $VISIBILITY"
echo "  Author: $AUTHOR_NAME <$AUTHOR_EMAIL>"
echo ""

read -p "Continue with these settings? (y/n): " CONFIRM
if [[ ! $CONFIRM =~ ^[Yy]$ ]]; then
    echo "Setup cancelled"
    exit 0
fi

echo ""
echo -e "${BLUE}Starting setup...${NC}"

# Configure git if requested
if [[ $CONFIG_GIT =~ ^[Yy]$ ]]; then
    echo -e "${BLUE}Configuring git...${NC}"
    git config --global user.name "$AUTHOR_NAME"
    git config --global user.email "$AUTHOR_EMAIL"
    echo -e "${GREEN}✓ Git configured${NC}"
fi

# Update LICENSE file
echo -e "${BLUE}Updating LICENSE...${NC}"
sed -i.bak "s/\[Your Name\]/$AUTHOR_NAME/" LICENSE && rm LICENSE.bak
echo -e "${GREEN}✓ LICENSE updated${NC}"

# Update pom.xml
echo -e "${BLUE}Updating pom.xml...${NC}"
if [[ "$OSTYPE" == "darwin"* ]]; then
    # macOS
    sed -i '' "s/io.github.placeholder/io.github.$GITHUB_USERNAME/g" pom.xml
    sed -i '' "s/placeholder/$GITHUB_USERNAME/g" pom.xml
    sed -i '' "s/Your Name/$AUTHOR_NAME/g" pom.xml
    sed -i '' "s/your.email@example.com/$AUTHOR_EMAIL/g" pom.xml
else
    # Linux
    sed -i "s/io.github.placeholder/io.github.$GITHUB_USERNAME/g" pom.xml
    sed -i "s/placeholder/$GITHUB_USERNAME/g" pom.xml
    sed -i "s/Your Name/$AUTHOR_NAME/g" pom.xml
    sed -i "s/your.email@example.com/$AUTHOR_EMAIL/g" pom.xml
fi
echo -e "${GREEN}✓ pom.xml updated${NC}"

# Initialize git repository
echo -e "${BLUE}Initializing git repository...${NC}"
if [ -d .git ]; then
    echo "Git repository already exists"
else
    git init
    echo -e "${GREEN}✓ Git repository initialized${NC}"
fi

# Add all files
echo -e "${BLUE}Adding files to git...${NC}"
git add .
git commit -m "Initial commit: AWS SQS Batch Client library

- High-performance batch streaming for AWS SQS
- Support for both Standard and FIFO queues
- Async I/O with configurable concurrency
- MIT License"
echo -e "${GREEN}✓ Initial commit created${NC}"

# Create GitHub repository
if [ "$USE_GH_CLI" = true ]; then
    echo -e "${BLUE}Creating GitHub repository...${NC}"
    
    # Check if already logged in
    if ! gh auth status &> /dev/null; then
        echo -e "${BLUE}Please authenticate with GitHub...${NC}"
        gh auth login
    fi
    
    # Create repository
    if [ "$VISIBILITY" = "private" ]; then
        gh repo create "$REPO_NAME" --private --source=. --remote=origin --push
    else
        gh repo create "$REPO_NAME" --public --source=. --remote=origin --push
    fi
    
    echo -e "${GREEN}✓ Repository created and pushed to GitHub${NC}"
else
    echo ""
    echo -e "${BLUE}GitHub CLI not available. Please create the repository manually:${NC}"
    echo ""
    echo "1. Go to https://github.com/new"
    echo "2. Repository name: $REPO_NAME"
    echo "3. Visibility: $VISIBILITY"
    echo "4. Do NOT initialize with README, .gitignore, or license"
    echo "5. Click 'Create repository'"
    echo ""
    echo "Then run these commands:"
    echo -e "${GREEN}git remote add origin https://github.com/$GITHUB_USERNAME/$REPO_NAME.git${NC}"
    echo -e "${GREEN}git branch -M main${NC}"
    echo -e "${GREEN}git push -u origin main${NC}"
    echo ""
    
    read -p "Press Enter after creating the repository to push..." 
    
    # Add remote and push
    git remote add origin "https://github.com/$GITHUB_USERNAME/$REPO_NAME.git" 2>/dev/null || git remote set-url origin "https://github.com/$GITHUB_USERNAME/$REPO_NAME.git"
    git branch -M main
    git push -u origin main
    
    echo -e "${GREEN}✓ Code pushed to GitHub${NC}"
fi

# Build the project
echo ""
echo -e "${BLUE}Building project with Maven...${NC}"
mvn clean install -DskipTests

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ Build successful${NC}"
else
    echo -e "${RED}✗ Build failed${NC}"
    exit 1
fi

echo ""
echo -e "${GREEN}=========================================="
echo "Setup completed successfully!"
echo "==========================================${NC}"
echo ""
echo "Repository URL: https://github.com/$GITHUB_USERNAME/$REPO_NAME"
echo ""
echo "Next steps:"
echo "1. Visit your repository on GitHub"
echo "2. Add a description and topics"
echo "3. Enable GitHub Actions (optional)"
echo "4. Publish to Maven Central (optional)"
echo ""
echo "To use the library:"
echo "  mvn clean install"
echo ""
echo -e "${GREEN}Happy coding! 🚀${NC}"